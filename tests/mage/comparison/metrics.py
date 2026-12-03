# Copyright 2026 Memgraph Ltd.
#
# Use of this software is governed by the Business Source License
# included in the file licenses/BSL.txt; by using this file, you agree to be bound by the terms of the Business Source
# License, and you may not use this file except in compliance with the Business Source License.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0, included in the file
# licenses/APL.txt.

"""Comparators, one per kind of algorithm output.

Each kind has its own invariances, and a comparator that ignores them reports
noise. A centrality score is meaningful up to a scale factor, so scores are
compared after normalisation and the raw scale factor is reported separately. A
component id is an arbitrary label, so partitions are compared as partitions. A
community partition from a heuristic is not reproducible even on one engine, so
it is scored by achieved modularity and by agreement with a planted partition
rather than by equality.
"""

import math
from collections import defaultdict
from typing import Dict, Iterable, List, Optional, Tuple

AGREE = "agree"
AGREE_AFTER_SCALING = "agree-after-scaling"
DIFFER = "differ"
INCOMPARABLE = "incomparable"


def fingerprint(value, kind: str, digits: int = 9) -> str:
    """A stable identity for one result, so repeated runs of the same call on
    the same graph can be counted as same or different answer. Partition labels
    are arbitrary, so a partition is fingerprinted by its groups."""
    if kind == "partition":
        canonical = sorted(tuple(sorted(group)) for group in _groups(value))
    elif kind == "pairs":
        canonical = sorted((k, round(v, digits)) for k, v in value.items())
    else:
        canonical = sorted((k, round(v, digits)) for k, v in value.items())
    return str(hash(repr(canonical)))


def _l1_normalise(values: Dict[int, float]) -> Dict[int, float]:
    total = sum(abs(v) for v in values.values())
    if total == 0:
        return dict(values)
    return {k: v / total for k, v in values.items()}


def _spearman(a: List[float], b: List[float]) -> Optional[float]:
    if len(a) < 3:
        return None

    def ranks(xs: List[float]) -> List[float]:
        order = sorted(range(len(xs)), key=lambda i: xs[i])
        out = [0.0] * len(xs)
        i = 0
        while i < len(order):
            j = i
            while j + 1 < len(order) and xs[order[j + 1]] == xs[order[i]]:
                j += 1
            shared = (i + j) / 2.0 + 1.0
            for k in range(i, j + 1):
                out[order[k]] = shared
            i = j + 1
        return out

    ra, rb = ranks(a), ranks(b)
    n = len(ra)
    mean_a, mean_b = sum(ra) / n, sum(rb) / n
    cov = sum((x - mean_a) * (y - mean_b) for x, y in zip(ra, rb))
    var_a = math.sqrt(sum((x - mean_a) ** 2 for x in ra))
    var_b = math.sqrt(sum((y - mean_b) ** 2 for y in rb))
    if var_a == 0 or var_b == 0:
        return None
    return cov / (var_a * var_b)


def _top_k_overlap(a: Dict[int, float], b: Dict[int, float], k: int) -> Optional[float]:
    if len(a) < k or len(b) < k:
        return None
    top_a = {i for i, _ in sorted(a.items(), key=lambda kv: (-kv[1], kv[0]))[:k]}
    top_b = {i for i, _ in sorted(b.items(), key=lambda kv: (-kv[1], kv[0]))[:k]}
    return len(top_a & top_b) / k


def compare_scores(left: Dict[int, float], right: Dict[int, float], tolerance: float) -> Dict:
    common = sorted(set(left) & set(right))
    result = {
        "kind": "score",
        "left_rows": len(left),
        "right_rows": len(right),
        "common": len(common),
        "only_left": len(set(left) - set(right)),
        "only_right": len(set(right) - set(left)),
    }
    if not common:
        result["verdict"] = INCOMPARABLE
        return result

    la = [left[i] for i in common]
    ra = [right[i] for i in common]
    result["max_abs_diff_raw"] = max(abs(x - y) for x, y in zip(la, ra))

    nl = _l1_normalise({i: left[i] for i in common})
    nr = _l1_normalise({i: right[i] for i in common})
    diffs = [abs(nl[i] - nr[i]) for i in common]
    result["max_abs_diff_normalised"] = max(diffs)
    result["mean_abs_diff_normalised"] = sum(diffs) / len(diffs)
    result["spearman"] = _spearman(la, ra)
    result["top10_overlap"] = _top_k_overlap(left, right, 10)
    result["top50_overlap"] = _top_k_overlap(left, right, 50)

    ratios = [y / x for x, y in zip(la, ra) if x not in (0, 0.0)]
    if ratios and max(ratios) - min(ratios) < 1e-6 * max(1.0, abs(ratios[0])):
        result["scale_factor"] = sum(ratios) / len(ratios)

    if result["max_abs_diff_raw"] <= tolerance and not result["only_left"] and not result["only_right"]:
        result["verdict"] = AGREE
    elif result["max_abs_diff_normalised"] <= max(tolerance, 1e-9):
        result["verdict"] = AGREE_AFTER_SCALING
    else:
        result["verdict"] = DIFFER
    return result


def _groups(labels: Dict[int, int]) -> List[frozenset]:
    buckets = defaultdict(set)
    for node, label in labels.items():
        buckets[label].add(node)
    return sorted(buckets.values(), key=lambda s: (len(s), min(s)))


def _pair_counts(left: Dict[int, int], right: Dict[int, int]) -> Tuple[int, int, int, int]:
    """Contingency pair counts for the Rand index, over the common nodes."""
    common = sorted(set(left) & set(right))
    table = defaultdict(int)
    row = defaultdict(int)
    col = defaultdict(int)
    for node in common:
        table[(left[node], right[node])] += 1
        row[left[node]] += 1
        col[right[node]] += 1

    def choose2(x: int) -> int:
        return x * (x - 1) // 2

    sum_table = sum(choose2(v) for v in table.values())
    sum_row = sum(choose2(v) for v in row.values())
    sum_col = sum(choose2(v) for v in col.values())
    total = choose2(len(common))
    return sum_table, sum_row, sum_col, total


def adjusted_rand_index(left: Dict[int, int], right: Dict[int, int]) -> Optional[float]:
    sum_table, sum_row, sum_col, total = _pair_counts(left, right)
    if total == 0:
        return None
    expected = sum_row * sum_col / total
    maximum = (sum_row + sum_col) / 2.0
    if maximum == expected:
        return 1.0
    return (sum_table - expected) / (maximum - expected)


def normalised_mutual_information(left: Dict[int, int], right: Dict[int, int]) -> Optional[float]:
    common = sorted(set(left) & set(right))
    n = len(common)
    if n == 0:
        return None
    joint = defaultdict(int)
    row = defaultdict(int)
    col = defaultdict(int)
    for node in common:
        joint[(left[node], right[node])] += 1
        row[left[node]] += 1
        col[right[node]] += 1
    mutual = 0.0
    for (a, b), count in joint.items():
        p = count / n
        mutual += p * math.log(p / ((row[a] / n) * (col[b] / n)))
    ha = -sum((v / n) * math.log(v / n) for v in row.values())
    hb = -sum((v / n) * math.log(v / n) for v in col.values())
    if ha == 0 and hb == 0:
        return 1.0
    if ha == 0 or hb == 0:
        return 0.0
    return mutual / math.sqrt(ha * hb)


def compare_partitions(left: Dict[int, int], right: Dict[int, int]) -> Dict:
    result = {
        "kind": "partition",
        "left_rows": len(left),
        "right_rows": len(right),
        "only_left": len(set(left) - set(right)),
        "only_right": len(set(right) - set(left)),
        "left_communities": len(set(left.values())),
        "right_communities": len(set(right.values())),
    }
    common = set(left) & set(right)
    if not common:
        result["verdict"] = INCOMPARABLE
        return result
    sub_left = {k: left[k] for k in common}
    sub_right = {k: right[k] for k in common}
    identical = _groups(sub_left) == _groups(sub_right)
    result["identical_partition"] = identical
    result["adjusted_rand_index"] = adjusted_rand_index(sub_left, sub_right)
    result["normalised_mutual_information"] = normalised_mutual_information(sub_left, sub_right)
    result["verdict"] = AGREE if identical and not result["only_left"] and not result["only_right"] else DIFFER
    return result


def canonical_pairs(rows: Iterable[Tuple[int, int, float]], drop_zero: bool = True) -> Dict[Tuple[int, int], float]:
    """Unordered pairs, keeping the larger similarity when both directions are
    reported. GDS reports a top-k list per node, so a pair can arrive twice."""
    out: Dict[Tuple[int, int], float] = {}
    for a, b, value in rows:
        if a == b:
            continue
        if drop_zero and value == 0:
            continue
        key = (a, b) if a < b else (b, a)
        if key not in out or value > out[key]:
            out[key] = value
    return out


def compare_pairs(left: Dict[Tuple[int, int], float], right: Dict[Tuple[int, int], float], tolerance: float) -> Dict:
    ls, rs = set(left), set(right)
    common = ls & rs
    result = {
        "kind": "pairs",
        "left_pairs": len(left),
        "right_pairs": len(right),
        "common_pairs": len(common),
        "only_left": len(ls - rs),
        "only_right": len(rs - ls),
        "pair_set_jaccard": len(common) / len(ls | rs) if (ls or rs) else None,
    }
    if common:
        diffs = [abs(left[k] - right[k]) for k in common]
        result["max_abs_diff"] = max(diffs)
        result["mean_abs_diff"] = sum(diffs) / len(diffs)
        values_agree = result["max_abs_diff"] <= tolerance
    else:
        values_agree = False
    result["verdict"] = (
        AGREE
        if values_agree and not result["only_left"] and not result["only_right"]
        else (AGREE_AFTER_SCALING if values_agree else DIFFER)
    )
    return result
