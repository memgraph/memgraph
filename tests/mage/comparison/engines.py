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

"""Bolt adapters for the two engines under comparison.

Both engines speak Bolt, so one driver serves both. What differs is the DDL
dialect, how a graph is handed to an algorithm, and how results name nodes.
Neo4j GDS needs the graph projected into its own in-memory store before an
algorithm runs; MAGE materialises its view inside each call. The adapters keep
those two costs separately measurable, because that difference is most of what
a user feels.
"""

import statistics
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from neo4j import GraphDatabase

LOAD_BATCH = 10_000
DELETE_BATCH = 50_000


@dataclass
class Timing:
    times: List[float] = field(default_factory=list)
    rows: int = 0
    over_budget: bool = False
    error: Optional[str] = None

    @property
    def median(self) -> Optional[float]:
        return statistics.median(self.times) if self.times else None

    def as_dict(self) -> Dict:
        return {
            "times": self.times,
            "median": self.median,
            "min": min(self.times) if self.times else None,
            "max": max(self.times) if self.times else None,
            "rows": self.rows,
            "over_budget": self.over_budget,
            "error": self.error,
        }


class Engine:
    node_label = "Node"
    rel_type = "REL"

    def __init__(self, name: str, uri: str, auth=None):
        self.name = name
        self.uri = uri
        self._driver = GraphDatabase.driver(uri, auth=auth)

    def close(self):
        self._driver.close()

    def run(self, query: str, params: Dict = None) -> List[Dict]:
        with self._driver.session() as session:
            return [record.data() for record in session.run(query, params or {})]

    def time_query(
        self, query: str, params: Dict = None, repeats: int = 3, warmup: int = 1, budget: float = 600.0
    ) -> Timing:
        """Wall clock as the client sees it, which is what a user waits for.

        A call that exceeds `budget` ends the repeat loop: the measurement is
        kept and flagged, so one slow cell cannot stall the whole sweep.
        """
        t = Timing()
        try:
            for _ in range(warmup):
                started = time.perf_counter()
                self.run(query, params)
                if time.perf_counter() - started > budget:
                    t.over_budget = True
                    break
            for _ in range(repeats):
                started = time.perf_counter()
                rows = self.run(query, params)
                elapsed = time.perf_counter() - started
                t.times.append(elapsed)
                t.rows = rows[0].get("n", 0) if rows and "n" in rows[0] else len(rows)
                if elapsed > budget:
                    t.over_budget = True
                    break
        except Exception as exc:  # a failing procedure is a result, not a crash
            t.error = f"{type(exc).__name__}: {exc}"
        return t

    # --- lifecycle, overridden per dialect ---

    def version(self) -> str:
        raise NotImplementedError

    def reset(self):
        while True:
            rows = self.run(f"MATCH (n) WITH n LIMIT {DELETE_BATCH} DETACH DELETE n RETURN count(*) AS n")
            if not rows or rows[0]["n"] == 0:
                return

    def create_index(self):
        raise NotImplementedError

    def counts(self) -> Tuple[int, int]:
        n = self.run("MATCH (n) RETURN count(n) AS n")[0]["n"]
        e = self.run("MATCH ()-[r]->() RETURN count(r) AS n")[0]["n"]
        return n, e

    def load(self, dataset) -> float:
        started = time.perf_counter()
        self.reset()
        self.create_index()
        for i in range(0, len(dataset.nodes), LOAD_BATCH):
            batch = dataset.nodes[i : i + LOAD_BATCH]
            self.run(
                f"UNWIND $rows AS r CREATE (n:{self.node_label}) "
                "SET n.id = r.id, n.part = r.part, n.prop = r.prop, n.vec = r.vec",
                {"rows": batch},
            )
        for i in range(0, len(dataset.edges), LOAD_BATCH):
            batch = [{"s": s, "t": t, "w": w} for s, t, w in dataset.edges[i : i + LOAD_BATCH]]
            self.run(
                f"UNWIND $rows AS r MATCH (a:{self.node_label} {{id: r.s}}), "
                f"(b:{self.node_label} {{id: r.t}}) "
                f"CREATE (a)-[e:{self.rel_type}]->(b) SET e.weight = r.w",
                {"rows": batch},
            )
        return time.perf_counter() - started


class MemgraphMage(Engine):
    kind = "memgraph"

    def version(self) -> str:
        return f"Memgraph {self.run('SHOW VERSION')[0]['version']}"

    def create_index(self):
        self.run(f"CREATE INDEX ON :{self.node_label}(id)")

    def prepare_graph(self, orientation: str, weighted: bool) -> float:
        """MAGE reads the stored graph directly, so there is nothing to project.
        The materialisation it does per call is charged to the algorithm."""
        return 0.0

    def release_graph(self):
        pass


class Neo4jGds(Engine):
    kind = "neo4j-gds"
    graph_name = "harness"

    def version(self) -> str:
        neo = self.run("CALL dbms.components() YIELD versions RETURN versions[0] AS v")[0]["v"]
        gds = self.run("RETURN gds.version() AS v")[0]["v"]
        return f"Neo4j {neo} + GDS {gds}"

    def create_index(self):
        self.run(f"CREATE INDEX node_id IF NOT EXISTS FOR (n:{self.node_label}) ON (n.id)")

    def prepare_graph(self, orientation: str, weighted: bool) -> float:
        self.release_graph()
        rel_config = {"orientation": orientation}
        if weighted:
            rel_config["properties"] = ["weight"]
        started = time.perf_counter()
        self.run(
            "CALL gds.graph.project($name, $labels, $rels, " "{nodeProperties: ['prop', 'part', 'vec']})",
            {
                "name": self.graph_name,
                "labels": [self.node_label],
                "rels": {self.rel_type: rel_config},
            },
        )
        return time.perf_counter() - started

    def release_graph(self):
        self.run("CALL gds.graph.drop($name, false) YIELD graphName RETURN graphName", {"name": self.graph_name})
