# Copyright 2023 Memgraph Ltd.
#
# Use of this software is governed by the Business Source License
# included in the file licenses/BSL.txt; by using this file, you agree to be bound by the terms of the Business Source
# License, and you may not use this file except in compliance with the Business Source License.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0, included in the file
# licenses/APL.txt.

import sys

import mgclient
import pytest
from common import connect, execute_and_fetch_all, memgraph

QUERY_PLAN = "QUERY PLAN"


# E2E tests for checking query semantic
# ------------------------------------


@pytest.fixture(scope="function")
def multi_db(request, connect):
    cursor = connect.cursor()
    if request.param:
        execute_and_fetch_all(cursor, "CREATE DATABASE clean")
        execute_and_fetch_all(cursor, "USE DATABASE clean")
        execute_and_fetch_all(cursor, "MATCH (n) DETACH DELETE n")
    pass
    yield connect


@pytest.mark.parametrize("multi_db", [False, True], indirect=True)
@pytest.mark.parametrize(
    "delete_query",
    [
        "ANALYZE GRAPH DELETE STATISTICS",
        "ANALYZE GRAPH ON LABELS * DELETE STATISTICS",
        "ANALYZE GRAPH ON LABELS :Label DELETE STATISTICS",
    ],
)
def test_analyze_graph_delete_statistics(delete_query, multi_db):
    """Tests that all variants of delete queries work as expected."""
    cursor = multi_db.cursor()
    execute_and_fetch_all(cursor, "FOREACH (i IN range(1, 100) | CREATE (n:Label {id1: i}));")
    execute_and_fetch_all(cursor, "FOREACH (i IN range(1, 50) | CREATE (n:Label {id2: i % 5}));")
    execute_and_fetch_all(cursor, "CREATE INDEX ON :Label(id1);")
    execute_and_fetch_all(cursor, "CREATE INDEX ON :Label(id2);")
    analyze_graph_results = execute_and_fetch_all(cursor, "ANALYZE GRAPH")
    assert len(analyze_graph_results) == 2
    delete_stats_results = execute_and_fetch_all(cursor, delete_query)
    assert len(delete_stats_results) == 2
    if delete_stats_results[0][1] == ["id1"]:
        first_index = 0
    else:
        first_index = 1
    assert delete_stats_results[first_index] == ("Label", ["id1"])
    assert delete_stats_results[1 - first_index] == ("Label", ["id2"])
    # An IN list is read one element per input row, so the planner cannot say what it admits and ranks the
    # two indexes by what they hold instead. With the statistics gone it takes id2, the smaller. This is
    # what shows the delete reached the planner.
    expected_in_explain_after_delete_analysis = [
        (f" * Produce {{n}}",),
        (f" * Filter {{n.id1}}",),
        (f" * ScanAllByLabelProperties (n :Label {{id2}})",),
        (f" * Unwind",),
        (f" * Once",),
    ]
    assert (
        execute_and_fetch_all(
            cursor, "EXPLAIN MATCH (n:Label) WHERE n.id1 IN [1, 2, 3] AND n.id2 IN [1, 2, 3] RETURN n;"
        )
        == expected_in_explain_after_delete_analysis
    )
    # A point lookup needs no statistics: id1 = 3 admits one entry and id2 = 3 admits ten, and the planner
    # reads that off the indexes themselves, so deleting the statistics does not change this plan.
    expected_point_explain_after_delete_analysis = [
        (f" * Produce {{n}}",),
        (f" * Filter {{n.id2}}",),
        (f" * ScanAllByLabelProperties (n :Label {{id1}})",),
        (f" * Once",),
    ]
    assert (
        execute_and_fetch_all(cursor, "EXPLAIN MATCH (n:Label) WHERE n.id2 = 3 AND n.id1 = 3 RETURN n;")
        == expected_point_explain_after_delete_analysis
    )
    execute_and_fetch_all(cursor, "DROP INDEX ON :Label(id1);")
    execute_and_fetch_all(cursor, "DROP INDEX ON :Label(id2);")


@pytest.mark.parametrize("multi_db", [False, True], indirect=True)
@pytest.mark.parametrize(
    "analyze_query",
    [
        "ANALYZE GRAPH",
        "ANALYZE GRAPH ON LABELS *",
        "ANALYZE GRAPH ON LABELS :Label",
    ],
)
def test_analyze_full_graph(analyze_query, multi_db):
    """Tests analyzing full graph and choosing better index based on the smaller average group size.
    It also tests querying based on labels by name.
    """
    cursor = multi_db.cursor()
    execute_and_fetch_all(cursor, "FOREACH (i IN range(1, 100) | CREATE (n:Label {id1: i}));")
    execute_and_fetch_all(cursor, "FOREACH (i IN range(1, 50) | CREATE (n:Label {id2: i % 5}));")
    execute_and_fetch_all(cursor, "CREATE INDEX ON :Label(id1);")
    execute_and_fetch_all(cursor, "CREATE INDEX ON :Label(id2);")
    # An IN list is read one element per input row, so the planner cannot say what it admits and has only
    # the two index sizes to go on. Before the analysis it takes id2, the smaller, and reads 31 entries.
    expected_explain_before_analysis = [
        (f" * Produce {{n}}",),
        (f" * Filter {{n.id1}}",),
        (f" * ScanAllByLabelProperties (n :Label {{id2}})",),
        (f" * Unwind",),
        (f" * Once",),
    ]
    assert (
        execute_and_fetch_all(
            cursor, "EXPLAIN MATCH (n:Label) WHERE n.id1 IN [1, 2, 3] AND n.id2 IN [1, 2, 3] RETURN n;"
        )
        == expected_explain_before_analysis
    )
    # Run analyze query
    analyze_graph_results = execute_and_fetch_all(cursor, analyze_query)
    assert len(analyze_graph_results) == 2
    if analyze_graph_results[0][1] == ["id1"]:
        first_index = 0
    else:
        first_index = 1
    # Check results
    assert analyze_graph_results[first_index] == ("Label", ["id1"], 100, 100, 1, 0, 0)
    assert analyze_graph_results[1 - first_index] == ("Label", ["id2"], 50, 5, 10, 0, 0)
    # An IN list is a set of equalities, which is exactly what an average group size describes: id1 holds one
    # vertex per value against id2's ten. The same query now takes id1 and reads 4 entries rather than 31.
    expected_explain_after_analysis = [
        (f" * Produce {{n}}",),
        (f" * Filter {{n.id2}}",),
        (f" * ScanAllByLabelProperties (n :Label {{id1}})",),
        (f" * Unwind",),
        (f" * Once",),
    ]
    assert (
        execute_and_fetch_all(
            cursor, "EXPLAIN MATCH (n:Label) WHERE n.id1 IN [1, 2, 3] AND n.id2 IN [1, 2, 3] RETURN n;"
        )
        == expected_explain_after_analysis
    )
    assert len(execute_and_fetch_all(cursor, "ANALYZE GRAPH DELETE STATISTICS")) == 2
    execute_and_fetch_all(cursor, "DROP INDEX ON :Label(id1);")
    execute_and_fetch_all(cursor, "DROP INDEX ON :Label(id2);")


@pytest.mark.parametrize("multi_db", [False, True], indirect=True)
@pytest.mark.parametrize(
    "analyze_query",
    [
        "ANALYZE GRAPH ON LABELS :NONEXISTING",
        "ANALYZE GRAPH ON LABELS :Label, :NONEXISTING",
        "ANALYZE GRAPH ON LABELS :NONEXISTING DELETE STATISTICS",
        "ANALYZE GRAPH ON LABELS :Label, :NONEXISTING DELETE STATISTICS",
    ],
)
def test_analyze_graph_missing_labels_rejected(analyze_query, multi_db):
    """A label list that names a label without an index fails instead of silently contributing nothing.

    The query reaches the client as an error naming the offending label, and the rejection happens before any
    statistics are written or cleared, so the plan the analysis would have changed stays as it was.
    """
    cursor = multi_db.cursor()
    execute_and_fetch_all(cursor, "FOREACH (i IN range(1, 100) | CREATE (n:Label {id1: i}));")
    execute_and_fetch_all(cursor, "FOREACH (i IN range(1, 50) | CREATE (n:Label {id2: i % 5}));")
    execute_and_fetch_all(cursor, "CREATE INDEX ON :Label(id1);")
    execute_and_fetch_all(cursor, "CREATE INDEX ON :Label(id2);")
    if "DELETE" in analyze_query:
        # Give the rejected DELETE statistics to leave behind.
        analyze_graph_results = execute_and_fetch_all(cursor, "ANALYZE GRAPH ON LABELS :Label")
        assert len(analyze_graph_results) == 2

    def explain():
        return execute_and_fetch_all(
            cursor, "EXPLAIN MATCH (n:Label) WHERE n.id1 IN [1, 2, 3] AND n.id2 IN [1, 2, 3] RETURN n;"
        )

    plan_before = explain()
    with pytest.raises(mgclient.DatabaseError) as exc_info:
        execute_and_fetch_all(cursor, analyze_query)
    assert "NONEXISTING" in str(exc_info.value)
    # No statistics were written or erased by the rejected statement, so the plan is unchanged.
    assert explain() == plan_before

    # The error is the normal post-authorization client error, never a transient one a driver would retry.
    neo4j = pytest.importorskip("neo4j", reason="neo4j driver required for the Bolt error-type check")
    from neo4j import GraphDatabase
    from neo4j.exceptions import ClientError

    with GraphDatabase.driver("bolt://localhost:7687", auth=None) as driver:
        with pytest.raises(ClientError):
            driver.execute_query("ANALYZE GRAPH ON LABELS :NONEXISTING")

    execute_and_fetch_all(cursor, "DROP INDEX ON :Label(id1);")
    execute_and_fetch_all(cursor, "DROP INDEX ON :Label(id2);")


# Explicit index choosing tests
# -----------------------------

@pytest.mark.parametrize("multi_db", [False, True], indirect=True)
def test_cardinality_different_avg_group_size_uniform_dist(multi_db):
    """Tests index optimization with indices both having uniform distribution but one has smaller avg. group size."""
    cursor = multi_db.cursor()
    execute_and_fetch_all(cursor, "FOREACH (i IN range(1, 100) | CREATE (n:Label {id1: i}));")
    execute_and_fetch_all(cursor, "FOREACH (i IN range(1, 100) | CREATE (n:Label {id2: i % 20}));")
    execute_and_fetch_all(cursor, "CREATE INDEX ON :Label(id1);")
    execute_and_fetch_all(cursor, "CREATE INDEX ON :Label(id2);")
    analyze_graph_results = execute_and_fetch_all(cursor, "ANALYZE GRAPH")
    if analyze_graph_results[0][1] == ["id1"]:
        first_index = 0
    else:
        first_index = 1
    # Check results
    assert analyze_graph_results[first_index] == ("Label", ["id1"], 100, 100, 1, 0, 0)
    assert analyze_graph_results[1 - first_index] == ("Label", ["id2"], 100, 20, 5, 0, 0)
    expected_explain_after_analysis = [
        (f" * Produce {{n}}",),
        (f" * Filter {{n.id2}}",),
        (f" * ScanAllByLabelProperties (n :Label {{id1}})",),
        (f" * Once",),
    ]
    assert (
        execute_and_fetch_all(cursor, "EXPLAIN MATCH (n:Label) WHERE n.id2 = 3 AND n.id1 = 3 RETURN n;")
        == expected_explain_after_analysis
    )
    assert len(execute_and_fetch_all(cursor, "ANALYZE GRAPH DELETE STATISTICS")) == 2
    execute_and_fetch_all(cursor, "DROP INDEX ON :Label(id1);")
    execute_and_fetch_all(cursor, "DROP INDEX ON :Label(id2);")


@pytest.mark.parametrize("multi_db", [False, True], indirect=True)
def test_cardinality_same_avg_group_size_uniform_dist_diff_vertex_count(multi_db):
    """Tests index choosing where both indices have uniform key distribution with same avg. group size but one has less vertices."""
    cursor = multi_db.cursor()
    execute_and_fetch_all(cursor, "FOREACH (i IN range(1, 100) | CREATE (n:Label {id1: i}));")
    execute_and_fetch_all(cursor, "FOREACH (i IN range(1, 50) | CREATE (n:Label {id2: i}));")
    execute_and_fetch_all(cursor, "CREATE INDEX ON :Label(id1);")
    execute_and_fetch_all(cursor, "CREATE INDEX ON :Label(id2);")
    analyze_graph_results = execute_and_fetch_all(cursor, "ANALYZE GRAPH")
    if analyze_graph_results[0][1] == ["id1"]:
        first_index = 0
    else:
        first_index = 1
    # Check results
    assert analyze_graph_results[first_index] == ("Label", ["id1"], 100, 100, 1, 0, 0)
    assert analyze_graph_results[1 - first_index] == ("Label", ["id2"], 50, 50, 1, 0, 0)
    expected_explain_after_analysis = [
        (f" * Produce {{n}}",),
        (f" * Filter {{n.id1}}",),
        (f" * ScanAllByLabelProperties (n :Label {{id2}})",),
        (f" * Once",),
    ]
    assert (
        execute_and_fetch_all(cursor, "EXPLAIN MATCH (n:Label) WHERE n.id2 = 3 AND n.id1 = 3 RETURN n;")
        == expected_explain_after_analysis
    )
    assert len(execute_and_fetch_all(cursor, "ANALYZE GRAPH DELETE STATISTICS")) == 2
    execute_and_fetch_all(cursor, "DROP INDEX ON :Label(id1);")
    execute_and_fetch_all(cursor, "DROP INDEX ON :Label(id2);")


@pytest.mark.parametrize("multi_db", [False, True], indirect=True)
def test_large_diff_in_num_vertices_v1(multi_db):
    """Tests that when one index has > 10x vertices than the other one, it should be chosen no matter avg group size and uniform distribution."""
    cursor = multi_db.cursor()
    execute_and_fetch_all(cursor, "FOREACH (i IN range(1, 1000) | CREATE (n:Label {id1: i}));")
    execute_and_fetch_all(cursor, "FOREACH (i IN range(1, 99) | CREATE (n:Label {id2: 1}));")
    execute_and_fetch_all(cursor, "CREATE INDEX ON :Label(id1);")
    execute_and_fetch_all(cursor, "CREATE INDEX ON :Label(id2);")
    analyze_graph_results = execute_and_fetch_all(cursor, "ANALYZE GRAPH")
    if analyze_graph_results[0][1] == ["id1"]:
        first_index = 0
    else:
        first_index = 1
    # Check results
    assert analyze_graph_results[first_index] == ("Label", ["id1"], 1000, 1000, 1, 0, 0)
    assert analyze_graph_results[1 - first_index] == ("Label", ["id2"], 99, 1, 99, 0, 0)
    expected_explain_after_analysis = [
        (f" * Produce {{n}}",),
        (f" * Filter {{n.id1}}",),
        (f" * ScanAllByLabelProperties (n :Label {{id2}})",),
        (f" * Once",),
    ]
    assert (
        execute_and_fetch_all(cursor, "EXPLAIN MATCH (n:Label) WHERE n.id2 = 3 AND n.id1 = 3 RETURN n;")
        == expected_explain_after_analysis
    )
    assert len(execute_and_fetch_all(cursor, "ANALYZE GRAPH DELETE STATISTICS")) == 2
    execute_and_fetch_all(cursor, "DROP INDEX ON :Label(id1);")
    execute_and_fetch_all(cursor, "DROP INDEX ON :Label(id2);")


@pytest.mark.parametrize("multi_db", [False, True], indirect=True)
def test_large_diff_in_num_vertices_v2(multi_db):
    """Tests that when one index has > 10x vertices than the other one, it should be chosen no matter avg group size and uniform distribution."""
    cursor = multi_db.cursor()
    execute_and_fetch_all(cursor, "FOREACH (i IN range(1, 99) | CREATE (n:Label {id1: 1}));")
    execute_and_fetch_all(cursor, "FOREACH (i IN range(1, 1000) | CREATE (n:Label {id2: i}));")
    execute_and_fetch_all(cursor, "CREATE INDEX ON :Label(id1);")
    execute_and_fetch_all(cursor, "CREATE INDEX ON :Label(id2);")
    analyze_graph_results = execute_and_fetch_all(cursor, "ANALYZE GRAPH")
    if analyze_graph_results[0][1] == ["id1"]:
        first_index = 0
    else:
        first_index = 1
    # Check results
    assert analyze_graph_results[first_index] == ("Label", ["id1"], 99, 1, 99, 0, 0)
    assert analyze_graph_results[1 - first_index] == ("Label", ["id2"], 1000, 1000, 1, 0, 0)
    expected_explain_after_analysis = [
        (f" * Produce {{n}}",),
        (f" * Filter {{n.id2}}",),
        (f" * ScanAllByLabelProperties (n :Label {{id1}})",),
        (f" * Once",),
    ]
    assert (
        execute_and_fetch_all(cursor, "EXPLAIN MATCH (n:Label) WHERE n.id2 = 3 AND n.id1 = 3 RETURN n;")
        == expected_explain_after_analysis
    )
    assert len(execute_and_fetch_all(cursor, "ANALYZE GRAPH DELETE STATISTICS")) == 2
    execute_and_fetch_all(cursor, "DROP INDEX ON :Label(id1);")
    execute_and_fetch_all(cursor, "DROP INDEX ON :Label(id2);")


@pytest.mark.parametrize("multi_db", [False, True], indirect=True)
def test_same_avg_group_size_diff_distribution(multi_db):
    """Tests index choice decision based on key distribution."""
    cursor = multi_db.cursor()
    # Setup first key distribution
    execute_and_fetch_all(cursor, "FOREACH (i IN range(1, 10) | CREATE (n:Label {id1: 1}));")
    execute_and_fetch_all(cursor, "FOREACH (i IN range(1, 30) | CREATE (n:Label {id1: 2}));")
    execute_and_fetch_all(cursor, "FOREACH (i IN range(1, 20) | CREATE (n:Label {id1: 3}));")
    execute_and_fetch_all(cursor, "FOREACH (i IN range(1, 35) | CREATE (n:Label {id1: 4}));")
    execute_and_fetch_all(cursor, "FOREACH (i IN range(1, 5) | CREATE (n:Label  {id1: 5}));")
    # Setup second key distribution
    execute_and_fetch_all(cursor, "FOREACH (i IN range(1, 20) | CREATE (n:Label {id2: 1}));")
    execute_and_fetch_all(cursor, "FOREACH (i IN range(1, 20) | CREATE (n:Label {id2: 2}));")
    execute_and_fetch_all(cursor, "FOREACH (i IN range(1, 20) | CREATE (n:Label {id2: 3}));")
    execute_and_fetch_all(cursor, "FOREACH (i IN range(1, 20) | CREATE (n:Label {id2: 4}));")
    execute_and_fetch_all(cursor, "FOREACH (i IN range(1, 20) | CREATE (n:Label {id2: 5}));")
    execute_and_fetch_all(cursor, "CREATE INDEX ON :Label(id1);")
    execute_and_fetch_all(cursor, "CREATE INDEX ON :Label(id2);")
    analyze_graph_results = execute_and_fetch_all(cursor, "ANALYZE GRAPH")
    if analyze_graph_results[0][1] == ["id1"]:
        first_index = 0
    else:
        first_index = 1
    # Check results
    assert analyze_graph_results[first_index] == ("Label", ["id1"], 100, 5, 20, 32.5, 0)
    assert analyze_graph_results[1 - first_index] == ("Label", ["id2"], 100, 5, 20, 0, 0)
    expected_explain_after_analysis = [
        (f" * Produce {{n}}",),
        (f" * Filter {{n.id1}}",),
        (f" * ScanAllByLabelProperties (n :Label {{id2}})",),
        (f" * Once",),
    ]
    assert (
        execute_and_fetch_all(cursor, "EXPLAIN MATCH (n:Label) WHERE n.id2 = 3 AND n.id1 = 3 RETURN n;")
        == expected_explain_after_analysis
    )
    assert len(execute_and_fetch_all(cursor, "ANALYZE GRAPH DELETE STATISTICS")) == 2
    execute_and_fetch_all(cursor, "DROP INDEX ON :Label(id1);")
    execute_and_fetch_all(cursor, "DROP INDEX ON :Label(id2);")


def test_given_supernode_when_expanding_then_expand_other_way_around(memgraph):
    memgraph.execute("FOREACH (i in range(1, 1000) | CREATE (:Node {id: i}));")
    memgraph.execute("CREATE (:SuperNode {id: 1});")
    memgraph.execute("CREATE INDEX ON :SuperNode(id);")
    memgraph.execute("CREATE INDEX ON :SuperNode;")
    memgraph.execute("CREATE INDEX ON :Node(id);")
    memgraph.execute("CREATE INDEX ON :Node;")
    memgraph.execute("match (n:Node) match (s:SuperNode {id: 1}) merge (n)<-[:HAS_REL_TO]-(s);")

    query = "explain match (n:Node) match (s:SuperNode {id: 1}) merge (n)<-[:HAS_REL_TO]-(s);"
    expected_explain = [
        f" * EmptyResult",
        f" * Merge",
        f" |\\ On Match",
        f" | * Expand (n)<-[anon3:HAS_REL_TO]-(s)",
        f" | * Once",
        f" |\\ On Create",
        f" | * CreateExpand (n)<-[anon3:HAS_REL_TO]-(s)",
        f" | * Once",
        f" * Cartesian {{n : s}}",
        f" |\\ ",
        f" | * ScanAllByLabelProperties (s :SuperNode {{id}})",
        f" | * Once",
        f" * ScanAllByLabel (n :Node)",
        f" * Once",
    ]

    result_without_analysis = list(memgraph.execute_and_fetch(query))
    result_without_analysis = [x[QUERY_PLAN] for x in result_without_analysis]
    assert expected_explain == result_without_analysis

    memgraph.execute("analyze graph;")

    expected_explain_after_analysis = [
        f" * EmptyResult",
        f" * Merge",
        f" |\\ On Match",
        f" | * Expand (n)<-[anon3:HAS_REL_TO]-(s)",
        f" | * Once",
        f" |\\ On Create",
        f" | * CreateExpand (n)<-[anon3:HAS_REL_TO]-(s)",
        f" | * Once",
        f" * Cartesian {{n : s}}",
        f" |\\ ",
        f" | * ScanAllByLabelProperties (s :SuperNode {{id}})",
        f" | * Once",
        f" * ScanAllByLabel (n :Node)",
        f" * Once",
    ]

    result_with_analysis = list(memgraph.execute_and_fetch(query))
    result_with_analysis = [x[QUERY_PLAN] for x in result_with_analysis]

    assert expected_explain_after_analysis == result_with_analysis


def test_given_supernode_when_subquery_then_carry_information_to_subquery(memgraph):
    memgraph.execute("FOREACH (i in range(1, 1000) | CREATE (:Node {id: i}));")
    memgraph.execute("FOREACH (i in range(1, 1000) | CREATE (:Node2 {id: i}));")
    memgraph.execute("CREATE (:SuperNode {id: 1});")
    memgraph.execute("CREATE INDEX ON :SuperNode(id);")
    memgraph.execute("CREATE INDEX ON :SuperNode;")
    memgraph.execute("CREATE INDEX ON :Node(id);")
    memgraph.execute("CREATE INDEX ON :Node;")
    memgraph.execute("CREATE INDEX ON :Node2(id);")
    memgraph.execute("CREATE INDEX ON :Node2;")

    memgraph.execute("match (n:Node) match (s:SuperNode {id: 1}) merge (n)<-[:HAS_REL_TO]-(s);")
    memgraph.execute("match (n:Node2) match (s:SuperNode {id: 1}) merge (n)<-[:HAS_REL_TO]-(s);")

    query = (
        "explain match (n:Node) match (s:SuperNode {id: 1}) call { with n, s merge (n)<-[:HAS_REL_TO]-(s) } return 1"
    )
    expected_explain = [
        f" * Produce {{0}}",
        f" * Accumulate",
        f" * Accumulate",
        f" * Apply (pass row)",
        f" |\\ ",
        f" | * EmptyResult",
        f" | * Merge",
        f" | |\\ On Match",
        f" | | * Expand (n)<-[anon3:HAS_REL_TO]-(s)",
        f" | | * Once",
        f" | |\\ On Create",
        f" | | * CreateExpand (n)<-[anon3:HAS_REL_TO]-(s)",
        f" | | * Once",
        f" | * Produce {{n, s}}",
        f" | * Once",
        f" * Cartesian {{n : s}}",
        f" |\\ ",
        f" | * ScanAllByLabelProperties (s :SuperNode {{id}})",
        f" | * Once",
        f" * ScanAllByLabel (n :Node)",
        f" * Once",
    ]

    result_without_analysis = list(memgraph.execute_and_fetch(query))
    result_without_analysis = [x[QUERY_PLAN] for x in result_without_analysis]
    assert expected_explain == result_without_analysis

    memgraph.execute("analyze graph;")

    expected_explain_after_analysis = [
        f" * Produce {{0}}",
        f" * Accumulate",
        f" * Accumulate",
        f" * Apply (pass row)",
        f" |\\ ",
        f" | * EmptyResult",
        f" | * Merge",
        f" | |\\ On Match",
        f" | | * Expand (n)<-[anon3:HAS_REL_TO]-(s)",
        f" | | * Once",
        f" | |\\ On Create",
        f" | | * CreateExpand (n)<-[anon3:HAS_REL_TO]-(s)",
        f" | | * Once",
        f" | * Produce {{n, s}}",
        f" | * Once",
        f" * Cartesian {{n : s}}",
        f" |\\ ",
        f" | * ScanAllByLabelProperties (s :SuperNode {{id}})",
        f" | * Once",
        f" * ScanAllByLabel (n :Node)",
        f" * Once",
    ]
    result_with_analysis = list(memgraph.execute_and_fetch(query))
    result_with_analysis = [x[QUERY_PLAN] for x in result_with_analysis]

    assert expected_explain_after_analysis == result_with_analysis


def test_given_supernode_when_subquery_and_union_then_carry_information(memgraph):
    memgraph.execute("FOREACH (i in range(1, 1000) | CREATE (:Node {id: i}));")
    memgraph.execute("FOREACH (i in range(1, 1000) | CREATE (:Node2 {id: i}));")
    memgraph.execute("CREATE (:SuperNode {id: 1});")
    memgraph.execute("CREATE INDEX ON :SuperNode(id);")
    memgraph.execute("CREATE INDEX ON :SuperNode;")
    memgraph.execute("CREATE INDEX ON :Node(id);")
    memgraph.execute("CREATE INDEX ON :Node;")
    memgraph.execute("CREATE INDEX ON :Node2(id);")
    memgraph.execute("CREATE INDEX ON :Node2;")

    memgraph.execute("match (n:Node) match (s:SuperNode {id: 1}) merge (n)<-[:HAS_REL_TO]-(s);")
    memgraph.execute("match (n:Node2) match (s:SuperNode {id: 1}) merge (n)<-[:HAS_REL_TO]-(s);")

    query = "explain match (n:Node) match (s:SuperNode {id: 1}) call { with n, s merge (n)<-[:HAS_REL_TO]-(s) } return s union all match (n:Node) match (s:SuperNode {id: 1}) call { with n, s merge (n)<-[:HAS_REL_TO]-(s) } return s;"
    expected_explain = [
        f" * Union {{s : s}}",
        f" |\\ ",
        f" | * Produce {{s}}",
        f" | * Accumulate",
        f" | * Accumulate",
        f" | * Apply (pass row)",
        f" | |\\ ",
        f" | | * EmptyResult",
        f" | | * Merge",
        f" | | |\\ On Match",
        f" | | | * Expand (n)<-[anon7:HAS_REL_TO]-(s)",
        f" | | | * Once",
        f" | | |\\ On Create",
        f" | | | * CreateExpand (n)<-[anon7:HAS_REL_TO]-(s)",
        f" | | | * Once",
        f" | | * Produce {{n, s}}",
        f" | | * Once",
        f" | * Cartesian {{n : s}}",
        f" | |\\ ",
        f" | | * ScanAllByLabelProperties (s :SuperNode {{id}})",
        f" | | * Once",
        f" | * ScanAllByLabel (n :Node)",
        f" | * Once",
        f" * Produce {{s}}",
        f" * Accumulate",
        f" * Accumulate",
        f" * Apply (pass row)",
        f" |\\ ",
        f" | * EmptyResult",
        f" | * Merge",
        f" | |\\ On Match",
        f" | | * Expand (n)<-[anon3:HAS_REL_TO]-(s)",
        f" | | * Once",
        f" | |\\ On Create",
        f" | | * CreateExpand (n)<-[anon3:HAS_REL_TO]-(s)",
        f" | | * Once",
        f" | * Produce {{n, s}}",
        f" | * Once",
        f" * Cartesian {{n : s}}",
        f" |\\ ",
        f" | * ScanAllByLabelProperties (s :SuperNode {{id}})",
        f" | * Once",
        f" * ScanAllByLabel (n :Node)",
        f" * Once",
    ]

    result_without_analysis = list(memgraph.execute_and_fetch(query))
    result_without_analysis = [x[QUERY_PLAN] for x in result_without_analysis]
    assert expected_explain == result_without_analysis

    memgraph.execute("analyze graph;")

    expected_explain_after_analysis = [
        f" * Union {{s : s}}",
        f" |\\ ",
        f" | * Produce {{s}}",
        f" | * Accumulate",
        f" | * Accumulate",
        f" | * Apply (pass row)",
        f" | |\\ ",
        f" | | * EmptyResult",
        f" | | * Merge",
        f" | | |\\ On Match",
        f" | | | * Expand (n)<-[anon7:HAS_REL_TO]-(s)",
        f" | | | * Once",
        f" | | |\\ On Create",
        f" | | | * CreateExpand (n)<-[anon7:HAS_REL_TO]-(s)",
        f" | | | * Once",
        f" | | * Produce {{n, s}}",
        f" | | * Once",
        f" | * Cartesian {{n : s}}",
        f" | |\\ ",
        f" | | * ScanAllByLabelProperties (s :SuperNode {{id}})",
        f" | | * Once",
        f" | * ScanAllByLabel (n :Node)",
        f" | * Once",
        f" * Produce {{s}}",
        f" * Accumulate",
        f" * Accumulate",
        f" * Apply (pass row)",
        f" |\\ ",
        f" | * EmptyResult",
        f" | * Merge",
        f" | |\\ On Match",
        f" | | * Expand (n)<-[anon3:HAS_REL_TO]-(s)",
        f" | | * Once",
        f" | |\\ On Create",
        f" | | * CreateExpand (n)<-[anon3:HAS_REL_TO]-(s)",
        f" | | * Once",
        f" | * Produce {{n, s}}",
        f" | * Once",
        f" * Cartesian {{n : s}}",
        f" |\\ ",
        f" | * ScanAllByLabelProperties (s :SuperNode {{id}})",
        f" | * Once",
        f" * ScanAllByLabel (n :Node)",
        f" * Once",
    ]
    result_with_analysis = list(memgraph.execute_and_fetch(query))
    result_with_analysis = [x[QUERY_PLAN] for x in result_with_analysis]

    assert expected_explain_after_analysis == result_with_analysis


def test_given_empty_graph_when_analyzing_graph_return_zero_degree(memgraph):
    memgraph.execute("CREATE INDEX ON :Node;")

    label_stats = next(memgraph.execute_and_fetch("analyze graph;"))

    expected_analysis = {
        "label": "Node",
        "property": None,
        "num estimation nodes": 0,
        "num groups": None,
        "avg group size": None,
        "chi-squared value": None,
        "avg degree": 0.0,
    }

    assert set(label_stats) == set(expected_analysis)


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-rA"]))
