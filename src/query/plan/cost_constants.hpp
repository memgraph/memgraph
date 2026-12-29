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
// pays the first and not the second. Yielding also costs more on a wider index, by a constant for
// each property the entry carries.
//
// The three were measured against a labelled vertex scan and then scaled to leave a single-slot
// index yielding everything it walks priced where it was. Every other operator here is a nominal
// figure, so raising one measured operator against them decides contests it was never measured
// for: an indexed join pays its inner scan once per outer row, and at the unscaled figures it
// loses to a cartesian product. What the measurement settles is how these three stand to each
// other, not where they all stand against the rest.
inline constexpr double kScanAllByLabelPropertiesEntry{0.267};
inline constexpr double kScanAllByLabelPropertiesRow{0.295};
inline constexpr double kScanAllByLabelPropertiesRowPerSlot{0.538};
/// What a scan of a single-slot index costs per entry. One bound makes the walk and the result the
/// same set, so every entry it steps becomes a row and both terms are paid on each.
inline constexpr double kScanAllByLabelProperties{kScanAllByLabelPropertiesEntry + kScanAllByLabelPropertiesRow +
                                                  kScanAllByLabelPropertiesRowPerSlot};
inline constexpr double kScanAllByPointDistance{1.1};
inline constexpr double kScanAllByPointWithinbbox{1.1};
inline constexpr double kScanAllByEdgeType{1.1};
// Reading a property index does cost more per row than reading a label or an edge-type one, by about a
// quarter again, whether the index is kept per edge type or across the whole graph. The figures stay nominal
// until the operators they are weighed against are measured too, since moving one of them alone decides
// contests on a difference that is an artefact of which constant got measured.
inline constexpr double kScanAllByEdgeTypeProperty{1.1};
inline constexpr double kScanAllByEdgeProperty{1.1};
inline constexpr double kScanAllByVertexProperty{1.1};
// Positioning a property index on one value, paid on every invocation of the seek before it yields a row.
inline constexpr double kIndexSeekProbe{6.5};
inline constexpr double kExpand{2.0};
inline constexpr double kExpandVariable{3.0};
inline constexpr double kFilter{1.5};
inline constexpr double kPrefetchProperties{1.0};  // per property read
inline constexpr double kEdgeUniquenessFilter{1.5};
inline constexpr double kUnwind{1.3};
inline constexpr double kForeach{1.0};
inline constexpr double kUnion{1.0};
// Hashing a row and probing the set of rows already seen, paid per input row; Distinct keeps every row it may.
inline constexpr double kDistinct{1.0};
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
