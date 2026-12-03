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

"""The algorithm pairs under comparison.

Each spec carries two queries per engine. The value query returns results keyed
by the `id` property so the two engines can be compared; the count query returns
only a row count, so a timing is not inflated by the per-row node lookup that
GDS needs and MAGE does not. Timings come from the count query, correctness from
the value query.

`orientation` is what GDS must project. Some GDS algorithms accept only an
undirected projection, which is a semantic difference from the MAGE procedure
rather than a harness detail, and it is recorded in `notes`.
"""

from dataclasses import dataclass, field
from typing import Dict, List, Optional

KIND_SCORE = "score"
KIND_PARTITION = "partition"
KIND_PAIRS = "pairs"


@dataclass
class Spec:
    key: str
    kind: str
    orientation: str
    mage_value: str
    mage_count: str
    gds_value: str
    gds_count: str
    oracle: Optional[str] = None
    max_nodes: Optional[int] = None
    correctness_max_nodes: Optional[int] = None
    datasets: Optional[List[str]] = None
    weighted: bool = False
    notes: str = ""
    tolerance: float = 1e-6
    tags: List[str] = field(default_factory=list)


def _count(call: str) -> str:
    return f"{call} RETURN count(*) AS n"


SPECS: List[Spec] = [
    Spec(
        key="pagerank",
        kind=KIND_SCORE,
        orientation="NATURAL",
        mage_value="CALL pagerank.get() YIELD node, rank " "RETURN node.id AS id, rank AS value",
        mage_count=_count("CALL pagerank.get() YIELD node, rank"),
        gds_value="CALL gds.pageRank.stream($graph, {maxIterations: 100, dampingFactor: 0.85, "
        "tolerance: 1e-5}) YIELD nodeId, score "
        "RETURN gds.util.asNode(nodeId).id AS id, score AS value",
        gds_count=_count(
            "CALL gds.pageRank.stream($graph, {maxIterations: 100, "
            "dampingFactor: 0.85, tolerance: 1e-5}) YIELD nodeId, score"
        ),
        oracle="pagerank",
        notes="MAGE normalises ranks to sum 1; GDS does not. Compared after L1 normalisation.",
        tolerance=1e-4,
        tags=["centrality"],
    ),
    Spec(
        key="pagerank_threaded",
        kind=KIND_SCORE,
        orientation="NATURAL",
        mage_value="CALL pagerank.get(100, 0.85, 1e-5, 22) YIELD node, rank " "RETURN node.id AS id, rank AS value",
        mage_count=_count("CALL pagerank.get(100, 0.85, 1e-5, 22) YIELD node, rank"),
        gds_value="CALL gds.pageRank.stream($graph, {maxIterations: 100, dampingFactor: 0.85, "
        "tolerance: 1e-5}) YIELD nodeId, score "
        "RETURN gds.util.asNode(nodeId).id AS id, score AS value",
        gds_count=_count(
            "CALL gds.pageRank.stream($graph, {maxIterations: 100, "
            "dampingFactor: 0.85, tolerance: 1e-5}) YIELD nodeId, score"
        ),
        oracle="pagerank",
        notes="Same as pagerank, with num_of_threads set to the core count. "
        "MAGE's default is 1 thread; GDS uses all cores by default.",
        tolerance=1e-4,
        tags=["centrality", "threading"],
    ),
    Spec(
        key="wcc",
        kind=KIND_PARTITION,
        orientation="NATURAL",
        mage_value="CALL weakly_connected_components.get() YIELD node, component_id "
        "RETURN node.id AS id, component_id AS value",
        mage_count=_count("CALL weakly_connected_components.get() YIELD node, component_id"),
        gds_value="CALL gds.wcc.stream($graph) YIELD nodeId, componentId "
        "RETURN gds.util.asNode(nodeId).id AS id, componentId AS value",
        gds_count=_count("CALL gds.wcc.stream($graph) YIELD nodeId, componentId"),
        oracle="wcc",
        notes="Component ids are arbitrary labels; compared as a partition.",
        tags=["connectivity"],
    ),
    Spec(
        key="louvain",
        kind=KIND_PARTITION,
        orientation="UNDIRECTED",
        mage_value="CALL community_detection.get() YIELD node, community_id "
        "RETURN node.id AS id, community_id AS value",
        mage_count=_count("CALL community_detection.get() YIELD node, community_id"),
        gds_value="CALL gds.louvain.stream($graph) YIELD nodeId, communityId "
        "RETURN gds.util.asNode(nodeId).id AS id, communityId AS value",
        gds_count=_count("CALL gds.louvain.stream($graph) YIELD nodeId, communityId"),
        oracle="modularity",
        notes="Heuristic and order-dependent, so an exact match is not expected. "
        "Scored by achieved modularity and by agreement with the planted partition.",
        tags=["community"],
    ),
    Spec(
        key="leiden",
        kind=KIND_PARTITION,
        orientation="UNDIRECTED",
        mage_value="CALL leiden_community_detection.get() YIELD node, community_id "
        "RETURN node.id AS id, community_id AS value",
        mage_count=_count("CALL leiden_community_detection.get() YIELD node, community_id"),
        gds_value="CALL gds.leiden.stream($graph, {randomSeed: 19}) YIELD nodeId, communityId "
        "RETURN gds.util.asNode(nodeId).id AS id, communityId AS value",
        gds_count=_count("CALL gds.leiden.stream($graph, {randomSeed: 19}) " "YIELD nodeId, communityId"),
        oracle="modularity",
        notes="Both are heuristics. Scored by achieved modularity and ground truth.",
        tags=["community"],
    ),
    Spec(
        key="betweenness",
        kind=KIND_SCORE,
        orientation="NATURAL",
        mage_value="CALL betweenness_centrality.get(true, false) YIELD node, betweenness_centrality "
        "RETURN node.id AS id, betweenness_centrality AS value",
        mage_count=_count("CALL betweenness_centrality.get(true, false) " "YIELD node, betweenness_centrality"),
        gds_value="CALL gds.betweenness.stream($graph) YIELD nodeId, score "
        "RETURN gds.util.asNode(nodeId).id AS id, score AS value",
        gds_count=_count("CALL gds.betweenness.stream($graph) YIELD nodeId, score"),
        oracle="betweenness",
        max_nodes=10_000,
        notes="MAGE called with normalized=false to match GDS, which returns raw sums.",
        tolerance=1e-6,
        tags=["centrality"],
    ),
    Spec(
        key="degree",
        kind=KIND_SCORE,
        orientation="NATURAL",
        mage_value='CALL degree_centrality.get("out") YIELD node, degree ' "RETURN node.id AS id, degree AS value",
        mage_count=_count('CALL degree_centrality.get("out") YIELD node, degree'),
        gds_value="CALL gds.degree.stream($graph) YIELD nodeId, score "
        "RETURN gds.util.asNode(nodeId).id AS id, score AS value",
        gds_count=_count("CALL gds.degree.stream($graph) YIELD nodeId, score"),
        oracle="out_degree",
        notes="MAGE asked for out-degree to match a NATURAL projection.",
        tags=["centrality"],
    ),
    Spec(
        key="node_similarity_jaccard",
        kind=KIND_PAIRS,
        orientation="NATURAL",
        mage_value="CALL node_similarity.jaccard() YIELD node1, node2, similarity "
        "RETURN node1.id AS id1, node2.id AS id2, similarity AS value",
        mage_count=_count("CALL node_similarity.jaccard() YIELD node1, node2, similarity"),
        gds_value="CALL gds.nodeSimilarity.stream($graph, {similarityCutoff: 0.0, topK: 4096}) "
        "YIELD node1, node2, similarity "
        "RETURN gds.util.asNode(node1).id AS id1, gds.util.asNode(node2).id AS id2, "
        "similarity AS value",
        gds_count=_count(
            "CALL gds.nodeSimilarity.stream($graph, {similarityCutoff: 0.0, "
            "topK: 4096}) YIELD node1, node2, similarity"
        ),
        oracle="jaccard",
        max_nodes=3_000,
        correctness_max_nodes=1_000,
        datasets=["bip_1k", "bip_2k", "bip_3k", "sf_200"],
        notes="GDS emits only pairs above the cutoff and caps per node with topK; MAGE emits "
        "every unordered pair including zeros. Compared on pairs with similarity > 0.",
        tolerance=1e-9,
        tags=["similarity"],
    ),
    Spec(
        key="knn",
        kind=KIND_PAIRS,
        orientation="NATURAL",
        mage_value="CALL knn.get({nodeProperties: ['vec'], topK: 5}) "
        "YIELD node, neighbour, similarity "
        "RETURN node.id AS id1, neighbour.id AS id2, similarity AS value",
        mage_count=_count("CALL knn.get({nodeProperties: ['vec'], topK: 5}) " "YIELD node, neighbour, similarity"),
        gds_value="CALL gds.knn.stream($graph, {nodeProperties: ['vec'], topK: 5}) "
        "YIELD node1, node2, similarity "
        "RETURN gds.util.asNode(node1).id AS id1, gds.util.asNode(node2).id AS id2, "
        "similarity AS value",
        gds_count=_count(
            "CALL gds.knn.stream($graph, {nodeProperties: ['vec'], topK: 5}) " "YIELD node1, node2, similarity"
        ),
        max_nodes=10_000,
        notes="Both are approximate nearest neighbour over a numeric node property.",
        tags=["similarity"],
    ),
]

BY_KEY: Dict[str, Spec] = {s.key: s for s in SPECS}


def selected(keys: Optional[List[str]]) -> List[Spec]:
    if not keys:
        return list(SPECS)
    missing = [k for k in keys if k not in BY_KEY]
    if missing:
        raise KeyError(f"unknown algorithms {missing}, known: {sorted(BY_KEY)}")
    return [BY_KEY[k] for k in keys]
