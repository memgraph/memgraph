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

"""Seeded graph generators.

Every generator is a pure function of its seed, so the same dataset can be
loaded into two engines and into the NetworkX oracle and be the same graph. Node
identity is the `id` property, never an engine-internal id: Memgraph and Neo4j
assign their own and they do not correspond.
"""

import random
from dataclasses import dataclass, field
from typing import Dict, List, Tuple


@dataclass
class Dataset:
    name: str
    nodes: List[Dict]
    edges: List[Tuple[int, int, float]]
    description: str = ""
    tags: List[str] = field(default_factory=list)

    @property
    def node_count(self) -> int:
        return len(self.nodes)

    @property
    def edge_count(self) -> int:
        return len(self.edges)


def _nodes(count: int, rng: random.Random, parts: List[int] = None) -> List[Dict]:
    return [
        {
            "id": i,
            "part": 0 if parts is None else parts[i],
            "prop": round(rng.uniform(0.0, 1.0), 6),
            "vec": [round(rng.uniform(0.0, 1.0), 6) for _ in range(3)],
        }
        for i in range(count)
    ]


def scale_free(name: str, n: int, edges_per_node: int, seed: int = 42) -> Dataset:
    """Preferential attachment. Each new node attaches to `edges_per_node`
    existing nodes chosen in proportion to their degree, which gives the skewed
    degree distribution real graphs have and the community algorithms need."""
    rng = random.Random(seed)
    targets: List[int] = []
    edges: List[Tuple[int, int, float]] = []
    seed_size = edges_per_node + 1
    for i in range(seed_size):
        for j in range(i):
            edges.append((i, j, round(rng.uniform(0.5, 2.0), 4)))
            targets.extend((i, j))
    for i in range(seed_size, n):
        chosen = set()
        # i distinct nodes exist at this point, which bounds how many distinct
        # targets can be drawn. Counting the distinct entries of `targets`
        # instead would make the generator quadratic in n.
        wanted = min(edges_per_node, i)
        while len(chosen) < wanted:
            chosen.add(targets[rng.randrange(len(targets))])
        for t in chosen:
            edges.append((i, t, round(rng.uniform(0.5, 2.0), 4)))
            targets.extend((i, t))
    return Dataset(
        name=name,
        nodes=_nodes(n, rng),
        edges=edges,
        description=f"preferential attachment, {n} nodes, {edges_per_node} edges per new node",
        tags=["scale-free"],
    )


def bipartite_skewed(name: str, left: int, right: int, per_left: int, seed: int = 42) -> Dataset:
    """The shape from issue #5291: every left node points at `per_left` right
    nodes, right-node popularity is skewed, so left nodes share many
    neighbours and all-pairs similarity has real work to do."""
    rng = random.Random(seed)
    popularity = [1.0 / (i + 1) for i in range(right)]
    total = sum(popularity)
    weights = [p / total for p in popularity]
    cumulative: List[float] = []
    running = 0.0
    for w in weights:
        running += w
        cumulative.append(running)

    def pick_right() -> int:
        x = rng.random()
        lo, hi = 0, right - 1
        while lo < hi:
            mid = (lo + hi) // 2
            if cumulative[mid] < x:
                lo = mid + 1
            else:
                hi = mid
        return lo

    edges: List[Tuple[int, int, float]] = []
    for d in range(left):
        chosen = set()
        guard = 0
        while len(chosen) < min(per_left, right) and guard < per_left * 50:
            chosen.add(pick_right())
            guard += 1
        for p in chosen:
            edges.append((d, left + p, 1.0))
    parts = [0] * left + [1] * right
    return Dataset(
        name=name,
        nodes=_nodes(left + right, rng, parts),
        edges=edges,
        description=f"bipartite, {left} left / {right} right, {per_left} edges per left node, skewed popularity",
        tags=["bipartite", "similarity"],
    )


def planted_communities(
    name: str, communities: int, per_community: int, p_in: float, p_out: float, seed: int = 42
) -> Dataset:
    """Planted partition. The generator knows the ground-truth communities, so
    a community algorithm can be scored against the truth and not only against
    the other engine."""
    rng = random.Random(seed)
    n = communities * per_community
    membership = [i // per_community for i in range(n)]
    edges: List[Tuple[int, int, float]] = []
    for u in range(n):
        for v in range(u + 1, n):
            p = p_in if membership[u] == membership[v] else p_out
            if rng.random() < p:
                edges.append((u, v, 1.0))
    ds = Dataset(
        name=name,
        nodes=_nodes(n, rng, membership),
        edges=edges,
        description=f"planted partition, {communities} communities of {per_community}, p_in={p_in}, p_out={p_out}",
        tags=["community", "ground-truth"],
    )
    return ds


CATALOG = {
    "sf_200": lambda: scale_free("sf_200", 200, 3, seed=1),
    "sf_2k": lambda: scale_free("sf_2k", 2_000, 5, seed=2),
    "sf_10k": lambda: scale_free("sf_10k", 10_000, 5, seed=3),
    "sf_100k": lambda: scale_free("sf_100k", 100_000, 5, seed=4),
    "bip_1k": lambda: bipartite_skewed("bip_1k", 800, 200, 10, seed=5),
    "bip_2k": lambda: bipartite_skewed("bip_2k", 1_800, 200, 10, seed=6),
    "bip_3k": lambda: bipartite_skewed("bip_3k", 2_800, 200, 10, seed=7),
    "planted_1k": lambda: planted_communities("planted_1k", 10, 100, 0.08, 0.004, seed=8),
}


def build(name: str) -> Dataset:
    if name not in CATALOG:
        raise KeyError(f"unknown dataset {name}, known: {sorted(CATALOG)}")
    return CATALOG[name]()
