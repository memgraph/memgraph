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

"""Attribute a MAGE procedure's cost to scan, view build, kernel and emission.

Needs `probe.so` loaded into the instance under test:

    cmake -B build -S . && cmake --build build
    docker cp build/probe.so <container>:/usr/lib/memgraph/query_modules/probe.so
    echo "CALL mg.load_all();" | mgconsole

Every call is wrapped in `RETURN count(*)` so a row is built and consumed inside
the server, which keeps these numbers comparable with the main harness and keeps
Bolt serialisation out of them.
"""

import argparse
import statistics
import sys
import time

sys.path.insert(0, "..")

import datasets  # noqa: E402  (sibling module, path set above)
from engines import MemgraphMage  # noqa: E402

STEPS = [
    ("cypher: count nodes", "MATCH (n) RETURN count(n) AS n"),
    ("cypher: count relationships", "MATCH ()-[r]->() RETURN count(r) AS n"),
    (
        "cypher: degree per node",
        "MATCH (n) OPTIONAL MATCH (n)-[r]->() WITH n, count(r) AS d RETURN count(*) AS n",
    ),
    ("probe: call overhead only", "CALL probe.noop() YIELD value RETURN count(*) AS n"),
    ("probe: scan all nodes", "CALL probe.scan_vertices() YIELD value RETURN count(*) AS n"),
    ("probe: scan all nodes and edges", "CALL probe.scan_edges() YIELD value RETURN count(*) AS n"),
    ("probe: build mg_graph view", "CALL probe.build_view() YIELD nodes RETURN count(*) AS n"),
    ("probe: build the same view as CSR", "CALL probe.build_view_csr() YIELD nodes RETURN count(*) AS n"),
    ("probe: view plus degree kernel", "CALL probe.view_degrees() YIELD value RETURN count(*) AS n"),
    ("probe: emit one int per node", "CALL probe.emit_ints() YIELD value RETURN count(*) AS n"),
    ("probe: emit one node per node (C++ API)", "CALL probe.emit_nodes() YIELD node RETURN count(*) AS n"),
    (
        "probe: emit node by id lookup (C API)",
        "CALL probe.emit_nodes_by_id() YIELD node RETURN count(*) AS n",
    ),
    (
        "real: degree_centrality.get",
        'CALL degree_centrality.get("out") YIELD node, degree RETURN count(*) AS n',
    ),
    (
        "real: weakly_connected_components.get",
        "CALL weakly_connected_components.get() YIELD node, component_id RETURN count(*) AS n",
    ),
    ("real: pagerank.get", "CALL pagerank.get() YIELD node, rank RETURN count(*) AS n"),
]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--uri", default="bolt://localhost:7731")
    p.add_argument("--dataset", default="sf_100k")
    p.add_argument("--repeats", type=int, default=5)
    p.add_argument("--skip-load", action="store_true")
    args = p.parse_args()

    engine = MemgraphMage("memgraph-mage", args.uri)
    dataset = datasets.build(args.dataset)
    if not args.skip_load:
        print(f"loading {dataset.name}: {dataset.node_count} nodes, {dataset.edge_count} edges", flush=True)
        engine.load(dataset)

    print(f"\n{'step':42s} {'median':>10s} {'min':>10s} {'max':>10s}")
    print("-" * 76)
    for label, query in STEPS:
        times = []
        try:
            engine.run(query)  # warmup
            for _ in range(args.repeats):
                started = time.perf_counter()
                engine.run(query)
                times.append(time.perf_counter() - started)
        except Exception as exc:
            print(f"{label:42s} {type(exc).__name__}: {str(exc)[:60]}")
            continue
        print(
            f"{label:42s} {statistics.median(times) * 1000:9.1f}ms "
            f"{min(times) * 1000:9.1f}ms {max(times) * 1000:9.1f}ms",
            flush=True,
        )
    engine.close()


if __name__ == "__main__":
    main()
