#!/usr/bin/env python3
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

"""Render a markdown report from one or more results files."""

import argparse
import json
from typing import Dict, List, Optional


def fmt_seconds(value: Optional[float]) -> str:
    if value is None:
        return "n/a"
    if value < 1:
        return f"{value * 1000:.0f}ms"
    return f"{value:.2f}s"


def fmt_ratio(mage: Optional[float], other: Optional[float]) -> str:
    if not mage or not other:
        return "n/a"
    if mage <= other:
        return f"{other / mage:.1f}x faster"
    return f"{mage / other:.1f}x slower"


def fmt_float(value, digits: int = 4) -> str:
    if value is None:
        return "n/a"
    if isinstance(value, bool):
        return "yes" if value else "no"
    return f"{value:.{digits}g}"


def _determinism_cell(d: Dict) -> str:
    parts = [f"{d['distinct_answers']} distinct of {d['successful']} runs"]
    if d["errors"]:
        parts.append(f"{d['errors']} errors")
    if d.get("max_relative_change_between_runs") is not None:
        parts.append(f"max relative change {fmt_float(d['max_relative_change_between_runs'], 3)}")
    if d.get("min_ari_between_runs") is not None:
        parts.append(f"lowest ARI between runs {fmt_float(d['min_ari_between_runs'], 3)}")
    return ", ".join(parts)


def correctness_cell(record: Dict) -> str:
    c = record.get("correctness") or {}
    if "error" in c:
        return f"error: {c['error'][:80]}"
    if "skipped" in c:
        return "not compared"
    verdict = c.get("verdict", "n/a")
    if c["kind"] == "score":
        extra = f"max diff {fmt_float(c.get('max_abs_diff_normalised'), 3)} normalised"
        if "scale_factor" in c:
            extra += f", scale x{fmt_float(c['scale_factor'], 6)}"
        if c.get("spearman") is not None:
            extra += f", spearman {fmt_float(c['spearman'], 4)}"
    elif c["kind"] == "partition":
        extra = (
            f"ARI {fmt_float(c.get('adjusted_rand_index'), 3)}, "
            f"NMI {fmt_float(c.get('normalised_mutual_information'), 3)}, "
            f"{c.get('left_communities')} vs {c.get('right_communities')} communities"
        )
    else:
        extra = (
            f"{c.get('common_pairs')} shared pairs, "
            f"{c.get('only_left')} MAGE only, {c.get('only_right')} GDS only, "
            f"max diff {fmt_float(c.get('max_abs_diff'), 3)}"
        )
    return f"{verdict} ({extra})"


def render(payloads: List[Dict]) -> str:
    env = payloads[0]["environment"]
    records: List[Dict] = []
    for p in payloads:
        records.extend(p["results"])

    out: List[str] = []
    out.append("# MAGE versus Neo4j GDS: correctness and performance\n")
    out.append(f"- {env['memgraph']}")
    out.append(f"- {env['neo4j']}")
    out.append(f"- {env['cpu_count']} cores, {env['platform']}")
    out.append(
        f"- {env['repeats']} timed repeats after {env['warmup']} warmup call(s), "
        f"median reported; budget {env['budget_seconds']}s per call"
    )
    out.append(f"- run started {env['started']}\n")

    out.append("## Correctness\n")
    out.append("| algorithm | dataset | nodes | verdict and evidence |")
    out.append("|---|---|---|---|")
    for r in records:
        out.append(f"| `{r['algorithm']}` | {r['dataset']} | {r['dataset_nodes']} | " f"{correctness_cell(r)} |")

    oracle_rows = [r for r in records if "vs_oracle_mage" in r]
    if oracle_rows:
        out.append("\n### Against the NetworkX oracle\n")
        out.append("| algorithm | dataset | MAGE vs oracle | GDS vs oracle |")
        out.append("|---|---|---|---|")
        for r in oracle_rows:
            m, g = r["vs_oracle_mage"], r["vs_oracle_gds"]
            out.append(
                f"| `{r['algorithm']}` | {r['dataset']} | "
                f"{m.get('verdict')} (max diff {fmt_float(m.get('max_abs_diff_normalised') or m.get('max_abs_diff'), 3)}) | "
                f"{g.get('verdict')} (max diff {fmt_float(g.get('max_abs_diff_normalised') or g.get('max_abs_diff'), 3)}) |"
            )

    community_rows = [r for r in records if "modularity_mage" in r]
    if community_rows:
        out.append("\n### Community quality\n")
        out.append(
            "| algorithm | dataset | MAGE modularity | GDS modularity | "
            "ground truth modularity | MAGE ARI vs truth | GDS ARI vs truth |"
        )
        out.append("|---|---|---|---|---|---|---|")
        for r in community_rows:
            out.append(
                f"| `{r['algorithm']}` | {r['dataset']} | {fmt_float(r.get('modularity_mage'))} | "
                f"{fmt_float(r.get('modularity_gds'))} | {fmt_float(r.get('modularity_ground_truth'))} | "
                f"{fmt_float(r.get('ari_vs_ground_truth_mage'), 3)} | "
                f"{fmt_float(r.get('ari_vs_ground_truth_gds'), 3)} |"
            )

    determinism_rows = [r for r in records if "determinism_mage" in r]
    if determinism_rows:
        out.append("\n## Determinism: same call, same graph, repeated\n")
        out.append(
            "A differing answer matters only if it differs by enough to read, so the "
            "size of the change is given with the count: the largest relative change "
            "in any value, or for a partition the lowest agreement with the first "
            "answer.\n"
        )
        out.append("| algorithm | dataset | MAGE | GDS |")
        out.append("|---|---|---|---|")
        for r in determinism_rows:
            out.append(
                f"| `{r['algorithm']}` | {r['dataset']} | "
                f"{_determinism_cell(r['determinism_mage'])} | "
                f"{_determinism_cell(r['determinism_gds'])} |"
            )

    out.append("\n## Performance\n")
    out.append(
        "MAGE materialises its graph view inside each call. GDS needs the graph "
        "projected into its own store first, which is reported separately: the "
        "algorithm column excludes it, the last column includes it.\n"
    )
    out.append(
        "| algorithm | dataset | nodes / edges | MAGE | GDS algorithm | "
        "GDS projection | MAGE vs GDS algorithm | MAGE vs GDS incl. projection |"
    )
    out.append("|---|---|---|---|---|---|---|---|")
    for r in records:
        tm, tg = r["timing_mage"], r["timing_gds"]
        mage, gds = tm["median"], tg["median"]
        projection = r.get("gds_projection_seconds")
        total = (gds + projection) if (gds is not None and projection is not None) else None
        mage_text = fmt_seconds(mage) if not tm.get("error") else "error"
        gds_text = fmt_seconds(gds) if not tg.get("error") else "error"
        out.append(
            f"| `{r['algorithm']}` | {r['dataset']} | "
            f"{r['dataset_nodes']} / {r['dataset_edges']} | {mage_text} | {gds_text} | "
            f"{fmt_seconds(projection)} | {fmt_ratio(mage, gds)} | {fmt_ratio(mage, total)} |"
        )

    errors = [(r, r["timing_mage"].get("error") or (r.get("correctness") or {}).get("error")) for r in records]
    errors = [(r, e) for r, e in errors if e]
    if errors:
        out.append("\n## Failures\n")
        for r, e in errors:
            out.append(f"- `{r['algorithm']}` on {r['dataset']}: {e[:300]}")

    out.append("\n## Conventions and caveats\n")
    seen = set()
    for r in records:
        note = r.get("notes")
        if note and note not in seen:
            seen.add(note)
            out.append(f"- `{r['algorithm']}`: {note}")
    return "\n".join(out) + "\n"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("inputs", nargs="+")
    p.add_argument("--out", default="-")
    args = p.parse_args()
    payloads = []
    for path in args.inputs:
        with open(path) as handle:
            payloads.append(json.load(handle))
    text = render(payloads)
    if args.out == "-":
        print(text)
    else:
        with open(args.out, "w") as handle:
            handle.write(text)
        print(f"wrote {args.out}")


if __name__ == "__main__":
    main()
