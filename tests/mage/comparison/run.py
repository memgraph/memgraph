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

"""Run the MAGE versus Neo4j GDS comparison and write results as JSON.

See README.md for the containers this expects. Results are written once and the
report is rendered from them separately, so a report can be rebuilt or a
measurement re-examined without paying for the sweep again.
"""

import argparse
import json
import platform
import socket
import sys
import time
from typing import Dict, List, Optional

import datasets as datasets_module
import oracle as oracle_module
from engines import MemgraphMage, Neo4jGds

import metrics
import specs as specs_module

ORACLE_MAX_NODES = {"betweenness": 600, "jaccard": 1200}
ORACLE_MAX_NODES_DEFAULT = 20_000

DEFAULT_DATASETS = ["sf_200", "planted_1k", "bip_1k", "bip_2k", "bip_3k", "sf_10k", "sf_100k"]


def parse_args():
    p = argparse.ArgumentParser(description="Compare MAGE algorithms with Neo4j GDS.")
    p.add_argument("--memgraph-uri", default="bolt://localhost:7731")
    p.add_argument("--neo4j-uri", default="bolt://localhost:7700")
    p.add_argument("--neo4j-user", default="neo4j")
    p.add_argument("--neo4j-password", default="harnesspass")
    p.add_argument("--datasets", default=",".join(DEFAULT_DATASETS))
    p.add_argument("--algorithms", default="", help="comma separated; default is all")
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--warmup", type=int, default=1)
    p.add_argument("--budget", type=float, default=300.0, help="seconds; a call over budget ends that cell's repeats")
    p.add_argument("--correctness-max-nodes", type=int, default=20_000)
    p.add_argument("--no-oracle", action="store_true")
    p.add_argument(
        "--determinism", type=int, default=0, help="repeat each value query this many times and count distinct answers"
    )
    p.add_argument("--probe", action="store_true", help="print versions and exit")
    p.add_argument("--out", default="results.json")
    return p.parse_args()


def canonical(rows: List[Dict], kind: str):
    if kind == specs_module.KIND_PAIRS:
        return metrics.canonical_pairs((r["id1"], r["id2"], r["value"]) for r in rows)
    return {r["id"]: r["value"] for r in rows}


def oracle_values(spec, dataset, cache: Dict):
    if not spec.oracle or spec.oracle not in oracle_module.ORACLES:
        return None
    cap = ORACLE_MAX_NODES.get(spec.oracle, ORACLE_MAX_NODES_DEFAULT)
    if dataset.node_count > cap:
        return None
    if spec.oracle not in cache:
        started = time.perf_counter()
        cache[spec.oracle] = oracle_module.ORACLES[spec.oracle](dataset)
        cache[f"{spec.oracle}__seconds"] = time.perf_counter() - started
    return cache[spec.oracle]


def determinism(engine, query: str, params: Optional[Dict], kind: str, runs: int) -> Dict:
    """Same call, same graph, several times.

    Counting distinct answers alone is misleading: a parallel float summation
    reorders and changes the last bits without changing anything a user reads.
    So the magnitude is reported too. For scores and pairs that is the largest
    relative change in any value; for partitions it is the lowest agreement
    with the first answer.
    """
    seen: List[str] = []
    errors: List[str] = []
    answers = []
    for _ in range(runs):
        try:
            rows = engine.run(query, params)
            value = canonical(rows, kind)
            answers.append(value)
            seen.append(metrics.fingerprint(value, kind))
        except Exception as exc:
            errors.append(f"{type(exc).__name__}: {exc}")

    result = {
        "runs": runs,
        "successful": len(seen),
        "distinct_answers": len(set(seen)),
        "errors": len(errors),
        "error_sample": errors[0][:200] if errors else None,
    }
    if len(answers) > 1:
        first = answers[0]
        if kind == specs_module.KIND_PARTITION:
            agreements = [metrics.adjusted_rand_index(first, other) for other in answers[1:]]
            agreements = [a for a in agreements if a is not None]
            result["min_ari_between_runs"] = min(agreements) if agreements else None
        else:
            worst = 0.0
            for other in answers[1:]:
                for key in set(first) & set(other):
                    base = abs(first[key])
                    if base > 0:
                        worst = max(worst, abs(first[key] - other[key]) / base)
            result["max_relative_change_between_runs"] = worst
    result["stable"] = len(set(seen)) <= 1 and not errors
    return result


def compare(kind: str, left, right, tolerance: float) -> Dict:
    if kind == specs_module.KIND_SCORE:
        return metrics.compare_scores(left, right, tolerance)
    if kind == specs_module.KIND_PARTITION:
        return metrics.compare_partitions(left, right)
    return metrics.compare_pairs(left, right, tolerance)


def applicable(spec, dataset) -> Optional[str]:
    if spec.datasets and dataset.name not in spec.datasets:
        return "not in this algorithm's dataset list"
    if spec.max_nodes and dataset.node_count > spec.max_nodes:
        return f"dataset larger than this algorithm's cap of {spec.max_nodes} nodes"
    return None


def main():
    args = parse_args()
    memgraph = MemgraphMage("memgraph-mage", args.memgraph_uri)
    neo4j = Neo4jGds("neo4j-gds", args.neo4j_uri, auth=(args.neo4j_user, args.neo4j_password))

    environment = {
        "host": socket.gethostname(),
        "platform": platform.platform(),
        "cpu_count": __import__("os").cpu_count(),
        "memgraph": memgraph.version(),
        "neo4j": neo4j.version(),
        "repeats": args.repeats,
        "warmup": args.warmup,
        "budget_seconds": args.budget,
        "started": time.strftime("%Y-%m-%dT%H:%M:%S"),
    }
    print(json.dumps(environment, indent=2))
    if args.probe:
        return 0

    chosen_specs = specs_module.selected([a for a in args.algorithms.split(",") if a] or None)
    results: List[Dict] = []

    for dataset_name in args.datasets.split(","):
        dataset = datasets_module.build(dataset_name)
        print(
            f"\n=== dataset {dataset.name}: {dataset.node_count} nodes, " f"{dataset.edge_count} edges ===", flush=True
        )
        load = {}
        for engine in (memgraph, neo4j):
            load[engine.name] = engine.load(dataset)
            nodes, edges = engine.counts()
            assert nodes == dataset.node_count, f"{engine.name}: {nodes} != {dataset.node_count}"
            assert edges == dataset.edge_count, f"{engine.name}: {edges} != {dataset.edge_count}"
            print(f"  loaded into {engine.name} in {load[engine.name]:.1f}s", flush=True)

        oracle_cache: Dict = {}
        wanted = [s for s in chosen_specs if applicable(s, dataset) is None]
        for spec in chosen_specs:
            reason = applicable(spec, dataset)
            if reason:
                print(f"  skip {spec.key}: {reason}", flush=True)

        for orientation in sorted({s.orientation for s in wanted}):
            projection_seconds = neo4j.prepare_graph(orientation, weighted=False)
            print(f"  GDS projection ({orientation}) in {projection_seconds:.2f}s", flush=True)

            for spec in [s for s in wanted if s.orientation == orientation]:
                record = {
                    "dataset": dataset.name,
                    "dataset_nodes": dataset.node_count,
                    "dataset_edges": dataset.edge_count,
                    "dataset_description": dataset.description,
                    "algorithm": spec.key,
                    "kind": spec.kind,
                    "orientation": orientation,
                    "notes": spec.notes,
                    "load_seconds": load,
                    "gds_projection_seconds": projection_seconds,
                }
                print(f"  {spec.key} ...", end="", flush=True)

                correctness_cap = spec.correctness_max_nodes or args.correctness_max_nodes
                if dataset.node_count <= correctness_cap:
                    try:
                        mage_rows = memgraph.run(spec.mage_value)
                        gds_rows = neo4j.run(spec.gds_value, {"graph": neo4j.graph_name})
                        left = canonical(mage_rows, spec.kind)
                        right = canonical(gds_rows, spec.kind)
                        record["correctness"] = compare(spec.kind, left, right, spec.tolerance)
                        if not args.no_oracle:
                            truth = oracle_values(spec, dataset, oracle_cache)
                            if truth is not None:
                                record["vs_oracle_mage"] = compare(spec.kind, left, truth, spec.tolerance)
                                record["vs_oracle_gds"] = compare(spec.kind, right, truth, spec.tolerance)
                        if spec.kind == specs_module.KIND_PARTITION:
                            record["modularity_mage"] = oracle_module.modularity(dataset, left)
                            record["modularity_gds"] = oracle_module.modularity(dataset, right)
                            truth_labels = oracle_module.ground_truth(dataset)
                            if truth_labels:
                                record["modularity_ground_truth"] = oracle_module.modularity(dataset, truth_labels)
                                record["ari_vs_ground_truth_mage"] = metrics.adjusted_rand_index(left, truth_labels)
                                record["ari_vs_ground_truth_gds"] = metrics.adjusted_rand_index(right, truth_labels)
                    except Exception as exc:
                        record["correctness"] = {"error": f"{type(exc).__name__}: {exc}"}
                else:
                    record["correctness"] = {"skipped": f"over correctness cap of {correctness_cap} nodes"}

                if args.determinism and dataset.node_count <= correctness_cap:
                    record["determinism_mage"] = determinism(
                        memgraph, spec.mage_value, None, spec.kind, args.determinism
                    )
                    record["determinism_gds"] = determinism(
                        neo4j, spec.gds_value, {"graph": neo4j.graph_name}, spec.kind, args.determinism
                    )

                record["timing_mage"] = memgraph.time_query(
                    spec.mage_count, None, args.repeats, args.warmup, args.budget
                ).as_dict()
                record["timing_gds"] = neo4j.time_query(
                    spec.gds_count, {"graph": neo4j.graph_name}, args.repeats, args.warmup, args.budget
                ).as_dict()

                mage_median = record["timing_mage"]["median"]
                gds_median = record["timing_gds"]["median"]
                verdict = record.get("correctness", {}).get("verdict", "n/a")
                print(f" mage={_fmt(mage_median)} gds={_fmt(gds_median)} [{verdict}]", flush=True)
                results.append(record)

        neo4j.release_graph()

    payload = {"environment": environment, "results": results}
    with open(args.out, "w") as handle:
        json.dump(payload, handle, indent=2)
    print(f"\nwrote {args.out} with {len(results)} rows")
    memgraph.close()
    neo4j.close()
    return 0


def _fmt(seconds: Optional[float]) -> str:
    if seconds is None:
        return "n/a"
    return f"{seconds * 1000:.0f}ms" if seconds < 1 else f"{seconds:.2f}s"


if __name__ == "__main__":
    sys.exit(main())
