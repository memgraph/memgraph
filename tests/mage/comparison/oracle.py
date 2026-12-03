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

"""A third opinion, from NetworkX.

Two engines that disagree tell you only that one is wrong. The oracle says
which, for the algorithms that have one right answer. It is deliberately slow
and simple, so it runs on the small datasets only.
"""

from typing import Dict, Optional, Tuple

import networkx as nx


def directed(dataset) -> nx.DiGraph:
    g = nx.DiGraph()
    g.add_nodes_from(n["id"] for n in dataset.nodes)
    for s, t, w in dataset.edges:
        g.add_edge(s, t, weight=w)
    return g


def undirected(dataset) -> nx.Graph:
    g = nx.Graph()
    g.add_nodes_from(n["id"] for n in dataset.nodes)
    for s, t, w in dataset.edges:
        g.add_edge(s, t, weight=w)
    return g


def pagerank(dataset) -> Dict[int, float]:
    return nx.pagerank(directed(dataset), alpha=0.85, tol=1e-10, max_iter=500)


def wcc(dataset) -> Dict[int, int]:
    labels: Dict[int, int] = {}
    for component_id, component in enumerate(nx.weakly_connected_components(directed(dataset))):
        for node in component:
            labels[node] = component_id
    return labels


def betweenness(dataset) -> Dict[int, float]:
    return nx.betweenness_centrality(directed(dataset), normalized=False)


def out_degree(dataset) -> Dict[int, float]:
    return {node: float(degree) for node, degree in directed(dataset).out_degree()}


def jaccard(dataset) -> Dict[Tuple[int, int], float]:
    """All-pairs Jaccard over undirected neighbour sets, zeros dropped."""
    g = undirected(dataset)
    neighbours = {node: set(g.neighbors(node)) for node in g.nodes}
    out: Dict[Tuple[int, int], float] = {}
    nodes = sorted(g.nodes)
    for i, a in enumerate(nodes):
        na = neighbours[a]
        if not na:
            continue
        for b in nodes[i + 1 :]:
            nb = neighbours[b]
            if not nb:
                continue
            intersection = len(na & nb)
            if intersection == 0:
                continue
            out[(a, b)] = intersection / len(na | nb)
    return out


def modularity(dataset, labels: Dict[int, int]) -> Optional[float]:
    g = undirected(dataset)
    present = [n for n in g.nodes if n in labels]
    if len(present) != g.number_of_nodes():
        g = g.subgraph(present).copy()
    groups: Dict[int, set] = {}
    for node in g.nodes:
        groups.setdefault(labels[node], set()).add(node)
    if not groups:
        return None
    try:
        return nx.community.modularity(g, list(groups.values()))
    except Exception:
        return None


def ground_truth(dataset) -> Optional[Dict[int, int]]:
    if "ground-truth" not in dataset.tags:
        return None
    return {n["id"]: n["part"] for n in dataset.nodes}


ORACLES = {
    "pagerank": pagerank,
    "wcc": wcc,
    "betweenness": betweenness,
    "out_degree": out_degree,
    "jaccard": jaccard,
}
