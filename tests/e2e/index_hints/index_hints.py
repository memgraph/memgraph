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
from common import memgraph


def test_label_index_hint(memgraph):
    memgraph.execute("FOREACH (i IN range(1, 50) | CREATE (n:Label1:Label2 {id: i}));")
    memgraph.execute("FOREACH (i IN range(1, 10) | CREATE (n:Label2 {id: i+50}));")
    memgraph.execute("CREATE INDEX ON :Label1;")
    memgraph.execute("CREATE INDEX ON :Label2;")

    expected_explain_no_hint = [
        " * Produce {n}",
        " * Filter (n :Label1:Label2)",
        " * ScanAllByLabel (n :Label1)",
        " * Once",
    ]
    expected_explain_with_hint = [row.replace("(n :Label1)", "(n :Label2)") for row in expected_explain_no_hint]

    explain_no_hint = [
        row["QUERY PLAN"] for row in memgraph.execute_and_fetch("EXPLAIN MATCH (n:Label1:Label2) RETURN n;")
    ]
    explain_with_hint = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch("EXPLAIN USING INDEX :Label2 MATCH (n:Label1:Label2) RETURN n;")
    ]

    assert explain_no_hint == expected_explain_no_hint and explain_with_hint == expected_explain_with_hint


def test_label_index_hint_alternative_orderings(memgraph):
    memgraph.execute("FOREACH (i IN range(1, 50) | CREATE (n:Label1:Label2:Label3 {id: i}));")
    memgraph.execute("FOREACH (i IN range(1, 10) | CREATE (n:Label2 {id: i+50}));")
    memgraph.execute("CREATE INDEX ON :Label1;")
    memgraph.execute("CREATE INDEX ON :Label2;")

    expected_explain_with_hint = [
        " * Produce {n}",
        " * Filter (n :Label1:Label2)",
        " * ScanAllByLabel (n :Label2)",
        " * Once",
    ]
    expected_explain_with_hint_ordering_3 = expected_explain_with_hint[:]
    expected_explain_with_hint_ordering_3[1] = " * Filter (n :Label1:Label2:Label3)"  # since it matches 3 labels

    explain_with_hint_ordering_1 = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch("EXPLAIN USING INDEX :Label2 MATCH (n:Label1:Label2) RETURN n;")
    ]
    explain_with_hint_ordering_2 = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch("EXPLAIN USING INDEX :Label2 MATCH (n:Label2:Label1) RETURN n;")
    ]
    explain_with_hint_ordering_3 = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch("EXPLAIN USING INDEX :Label2 MATCH (n:Label3:Label2:Label1) RETURN n;")
    ]

    assert (
        expected_explain_with_hint == explain_with_hint_ordering_1 == explain_with_hint_ordering_2
        and expected_explain_with_hint_ordering_3 == explain_with_hint_ordering_3
    )


def test_multiple_label_index_hints(memgraph):
    memgraph.execute("FOREACH (i IN range(1, 50) | CREATE (n:Label1:Label2 {id: i}));")
    memgraph.execute("FOREACH (i IN range(1, 10) | CREATE (n:Label2 {id: i+50}));")
    memgraph.execute("CREATE INDEX ON :Label0;")
    memgraph.execute("CREATE INDEX ON :Label2;")

    expected_explain_with_hint = [
        " * Produce {n}",
        " * Filter (n :Label1:Label2)",
        " * ScanAllByLabel (n :Label2)",
        " * Once",
    ]

    explain_with_hint = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch("EXPLAIN USING INDEX :Label0, :Label2 MATCH (n:Label1:Label2) RETURN n;")
    ]

    assert explain_with_hint == expected_explain_with_hint


def test_multiple_applicable_label_index_hints(memgraph):
    # Out of all applicable index hints, the first one given in the query should be used
    memgraph.execute("FOREACH (i IN range(1, 50) | CREATE (n:Label1:Label2:Label3 {id: i}));")
    memgraph.execute("CREATE INDEX ON :Label1;")
    memgraph.execute("CREATE INDEX ON :Label2;")
    memgraph.execute("CREATE INDEX ON :Label3;")

    expected_explain_with_hint = [
        " * Produce {n}",
        " * Filter (n :Label2:Label3)",
        " * ScanAllByLabel (n :Label3)",
        " * Once",
    ]

    explain_with_hint = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch("EXPLAIN USING INDEX :Label3, :Label2 MATCH (n:Label2:Label3) RETURN n;")
    ]

    assert explain_with_hint == expected_explain_with_hint


def test_multiple_applicable_label_index_hints_alternative_orderings(memgraph):
    # Out of all applicable index hints, the first one given in the query should be used
    memgraph.execute("FOREACH (i IN range(1, 50) | CREATE (n:Label1:Label2:Label3 {id: i}));")
    memgraph.execute("CREATE INDEX ON :Label1;")
    memgraph.execute("CREATE INDEX ON :Label2;")
    memgraph.execute("CREATE INDEX ON :Label3;")

    expected_explain_with_hint_1 = [
        " * Produce {n}",
        " * Filter (n :Label2:Label3)",
        " * ScanAllByLabel (n :Label3)",
        " * Once",
    ]
    expected_explain_with_hint_2 = [row.replace("(n :Label3)", "(n :Label2)") for row in expected_explain_with_hint_1]

    explain_with_hint_ordering_1a = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch("EXPLAIN USING INDEX :Label3, :Label2 MATCH (n:Label2:Label3) RETURN n;")
    ]
    explain_with_hint_ordering_1b = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch("EXPLAIN USING INDEX :Label3, :Label2 MATCH (n:Label3:Label2) RETURN n;")
    ]
    explain_with_hint_ordering_2a = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch("EXPLAIN USING INDEX :Label2, :Label3 MATCH (n:Label2:Label3) RETURN n;")
    ]
    explain_with_hint_ordering_2b = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch("EXPLAIN USING INDEX :Label2, :Label3 MATCH (n:Label3:Label2) RETURN n;")
    ]
    assert (expected_explain_with_hint_1 == explain_with_hint_ordering_1a == explain_with_hint_ordering_1b) and (
        expected_explain_with_hint_2 == explain_with_hint_ordering_2a == explain_with_hint_ordering_2b
    )


def test_label_property_index_hint(memgraph):
    memgraph.execute("FOREACH (i IN range(1, 100) | CREATE (n:Label {id1: i}));")
    memgraph.execute("FOREACH (i IN range(1, 50) | CREATE (n:Label {id2: i % 5}));")
    memgraph.execute("CREATE INDEX ON :Label(id1);")
    memgraph.execute("CREATE INDEX ON :Label(id2);")

    # id1 = 3 admits one entry where id2 = 3 admits ten, so the planner reaches the selective index on its
    # own. The hint has to name the other one for obeying it to show as a different plan.
    expected_explain_no_hint = [
        " * Produce {n}",
        " * Filter {n.id2}",
        " * ScanAllByLabelProperties (n :Label {id1})",
        " * Once",
    ]
    expected_explain_with_hint = [
        row.replace("(n :Label {id1})", "(n :Label {id2})").replace(" * Filter {n.id2}", " * Filter {n.id1}")
        for row in expected_explain_no_hint
    ]

    explain_no_hint = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch("EXPLAIN MATCH (n:Label) WHERE n.id2 = 3 AND n.id1 = 3 RETURN n;")
    ]
    explain_with_hint = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch(
            "EXPLAIN USING INDEX :Label(id2) MATCH (n:Label) WHERE n.id2 = 3 AND n.id1 = 3 RETURN n;"
        )
    ]

    assert explain_no_hint == expected_explain_no_hint and explain_with_hint == expected_explain_with_hint


def test_label_property_nested_index_hint(memgraph):
    memgraph.execute("CREATE INDEX ON :Label1(a.b, c.d);")
    memgraph.execute("CREATE INDEX ON :Label2(a.b, c.d);")

    explain_with_hint_label1 = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch(
            "EXPLAIN USING INDEX :Label1(a.b, c.d) MATCH (x:Label1)-[r]->(y:Label2) WHERE x.a.b = 23 AND y.a.b = 24 RETURN *;"
        )
    ]

    expected_explain_with_hint_label1 = [
        " * Produce {r, x, y}",
        " * Filter (y :Label2), {y.a.b}",
        " * Expand (x)-[r]->(y)",
        " * ScanAllByLabelProperties (x :Label1 {a.b, c.d})",
        " * Once",
    ]

    assert explain_with_hint_label1 == expected_explain_with_hint_label1

    explain_with_hint_label2 = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch(
            "EXPLAIN USING INDEX :Label2(a.b, c.d) MATCH (x:Label1)-[r]->(y:Label2) WHERE x.a.b = 23 AND y.a.b = 24 RETURN *;"
        )
    ]

    expected_explain_with_hint_label2 = [
        " * Produce {r, x, y}",
        " * Filter (x :Label1), {x.a.b}",
        " * Expand (y)<-[r]-(x)",
        " * ScanAllByLabelProperties (y :Label2 {a.b, c.d})",
        " * Once",
    ]

    assert explain_with_hint_label2 == expected_explain_with_hint_label2


def test_label_property_composite_index_hint_prefix(memgraph):
    memgraph.execute("CREATE INDEX ON :Label1(a);")
    memgraph.execute("CREATE INDEX ON :Label1(a, b.c);")
    memgraph.execute("CREATE INDEX ON :Label1(a, b.c, d.e.f);")

    explain_with_hint_label1 = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch(
            "EXPLAIN USING INDEX :Label1(a) MATCH (x:Label1) WHERE x.a = 42 AND x.b.c = 23 AND x.d.e.f = 11 RETURN *;"
        )
    ]

    expected_explain_with_hint_label1 = [
        " * Produce {x}",
        " * Filter {x.b.c}, {x.d.e.f}",
        " * ScanAllByLabelProperties (x :Label1 {a})",
        " * Once",
    ]

    assert explain_with_hint_label1 == expected_explain_with_hint_label1

    explain_with_hint_label2 = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch(
            "EXPLAIN USING INDEX :Label1(a, b.c) MATCH (x:Label1) WHERE x.a = 42 AND x.b.c = 23 AND x.d.e.f = 11 RETURN *;"
        )
    ]

    expected_explain_with_hint_label2 = [
        " * Produce {x}",
        " * Filter {x.d.e.f}",
        " * ScanAllByLabelProperties (x :Label1 {a, b.c})",
        " * Once",
    ]

    assert explain_with_hint_label2 == expected_explain_with_hint_label2

    explain_with_hint_label3 = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch(
            "EXPLAIN USING INDEX :Label1(a, b.c, d.e.f) MATCH (x:Label1) WHERE x.a = 42 AND x.b.c = 23 AND x.d.e.f = 11 RETURN *;"
        )
    ]

    expected_explain_with_hint_label3 = [
        " * Produce {x}",
        " * ScanAllByLabelProperties (x :Label1 {a, b.c, d.e.f})",
        " * Once",
    ]

    assert explain_with_hint_label3 == expected_explain_with_hint_label3


def test_label_property_index_hint_alternative_orderings(memgraph):
    memgraph.execute("FOREACH (i IN range(1, 100) | CREATE (n:Label {id1: i}));")
    memgraph.execute("FOREACH (i IN range(1, 50) | CREATE (n:Label {id2: i % 5}));")
    memgraph.execute("CREATE INDEX ON :Label(id1);")
    memgraph.execute("CREATE INDEX ON :Label(id2);")

    # The planner reaches id1 on its own, so hinting it would leave the hinted and unhinted plans the
    # same and the assertion would hold with hints ignored entirely.
    expected_explain_with_hint = [
        " * Produce {n}",
        " * Filter {n.id1}",
        " * ScanAllByLabelProperties (n :Label {id2})",
        " * Once",
    ]

    explain_with_hint_ordering_1 = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch(
            "EXPLAIN USING INDEX :Label(id2) MATCH (n:Label) WHERE n.id2 = 3 AND n.id1 = 3 RETURN n;"
        )
    ]
    explain_with_hint_ordering_2 = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch(
            "EXPLAIN USING INDEX :Label(id2) MATCH (n:Label) WHERE n.id1 = 3 AND n.id2 = 3 RETURN n;"
        )
    ]

    assert expected_explain_with_hint == explain_with_hint_ordering_1 == explain_with_hint_ordering_2


def test_multiple_label_property_index_hints(memgraph):
    memgraph.execute("FOREACH (i IN range(1, 100) | CREATE (n:Label {id1: i}));")
    memgraph.execute("FOREACH (i IN range(1, 50) | CREATE (n:Label {id2: i % 5}));")
    memgraph.execute("CREATE INDEX ON :Label(id0);")
    memgraph.execute("CREATE INDEX ON :Label(id1);")

    expected_explain_with_hint = [
        " * Produce {n}",
        " * Filter {n.id2}",
        " * ScanAllByLabelProperties (n :Label {id1})",
        " * Once",
    ]

    explain_with_hint = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch(
            "EXPLAIN USING INDEX :Label(id0), :Label(id1) MATCH (n:Label) WHERE n.id2 = 3 AND n.id1 = 3 RETURN n;"
        )
    ]
    explain_with_hint_alternative_ordering = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch(
            "EXPLAIN USING INDEX :Label(id0), :Label(id1) MATCH (n:Label) WHERE n.id1 = 3 AND n.id2 = 3 RETURN n;"
        )
    ]

    assert explain_with_hint == expected_explain_with_hint == explain_with_hint_alternative_ordering


def test_multiple_applicable_label_property_index_hints(memgraph):
    # Out of all applicable index hints, the first one given in the query should be used
    memgraph.execute("FOREACH (i IN range(1, 100) | CREATE (n:Label {id1: i}));")
    memgraph.execute("FOREACH (i IN range(1, 50) | CREATE (n:Label {id2: i % 5}));")
    memgraph.execute("CREATE INDEX ON :Label(id1);")
    memgraph.execute("CREATE INDEX ON :Label(id2);")

    # id2 goes first and is not what the planner would choose unaided, so taking it is what shows the
    # first applicable hint won.
    expected_explain_with_hint = [
        " * Produce {n}",
        " * Filter {n.id1}",
        " * ScanAllByLabelProperties (n :Label {id2})",
        " * Once",
    ]

    explain_with_hint = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch(
            "EXPLAIN USING INDEX :Label(id2), :Label(id1) MATCH (n:Label) WHERE n.id2 = 3 AND n.id1 = 3 RETURN n;"
        )
    ]

    assert explain_with_hint == expected_explain_with_hint


def test_multiple_applicable_label_property_index_hints_alternative_orderings(memgraph):
    # Out of all applicable index hints, the first one given in the query should be used
    memgraph.execute("FOREACH (i IN range(1, 100) | CREATE (n:Label {id1: i}));")
    memgraph.execute("FOREACH (i IN range(1, 50) | CREATE (n:Label {id2: i % 5}));")
    memgraph.execute("CREATE INDEX ON :Label(id1);")
    memgraph.execute("CREATE INDEX ON :Label(id2);")

    expected_explain_with_hint_1 = [
        " * Produce {n}",
        " * Filter {n.id2}",
        " * ScanAllByLabelProperties (n :Label {id1})",
        " * Once",
    ]
    expected_explain_with_hint_2 = [
        row.replace("(n :Label {id1})", "(n :Label {id2})").replace(" * Filter {n.id2}", " * Filter {n.id1}")
        for row in expected_explain_with_hint_1
    ]

    explain_with_hint_ordering_1a = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch(
            "EXPLAIN USING INDEX :Label(id1), :Label(id2) MATCH (n:Label) WHERE n.id2 = 3 AND n.id1 = 3 RETURN n;"
        )
    ]
    explain_with_hint_ordering_1b = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch(
            "EXPLAIN USING INDEX :Label(id1), :Label(id2) MATCH (n:Label) WHERE n.id1 = 3 AND n.id2 = 3 RETURN n;"
        )
    ]
    explain_with_hint_ordering_2a = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch(
            "EXPLAIN USING INDEX :Label(id2), :Label(id1) MATCH (n:Label) WHERE n.id2 = 3 AND n.id1 = 3 RETURN n;"
        )
    ]
    explain_with_hint_ordering_2b = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch(
            "EXPLAIN USING INDEX :Label(id2), :Label(id1) MATCH (n:Label) WHERE n.id1 = 3 AND n.id2 = 3 RETURN n;"
        )
    ]

    assert (expected_explain_with_hint_1 == explain_with_hint_ordering_1a == explain_with_hint_ordering_1b) and (
        expected_explain_with_hint_2 == explain_with_hint_ordering_2a == explain_with_hint_ordering_2b
    )


def test_union_applicable_in_left_branch(memgraph):
    memgraph.execute("FOREACH (i IN range(1, 50) | CREATE (n:Label1:Label2 {id: i}));")
    memgraph.execute("FOREACH (i IN range(1, 10) | CREATE (n:Label2 {id: i+50}));")
    memgraph.execute("CREATE INDEX ON :Label1;")
    memgraph.execute("CREATE INDEX ON :Label2;")

    expected_explain_with_hint = [
        " * Distinct",
        " * Union {n : n}",
        " |\\ ",
        " | * Produce {n}",
        " | * ScanAllByLabel (n :Label2)",
        " | * Once",
        " * Produce {n}",
        " * ScanAllByLabel (n :Label1)",
        " * Once",
    ]

    explain_with_hint = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch(
            "EXPLAIN USING INDEX :Label1 MATCH (n:Label1) RETURN n UNION MATCH (n:Label2) RETURN n;"
        )
    ]

    assert explain_with_hint == expected_explain_with_hint


def test_union_applicable_in_right_branch(memgraph):
    memgraph.execute("FOREACH (i IN range(1, 50) | CREATE (n:Label1:Label2 {id: i}));")
    memgraph.execute("FOREACH (i IN range(1, 10) | CREATE (n:Label2 {id: i+50}));")
    memgraph.execute("CREATE INDEX ON :Label1;")
    memgraph.execute("CREATE INDEX ON :Label2;")

    expected_explain_with_hint = [
        " * Distinct",
        " * Union {n : n}",
        " |\\ ",
        " | * Produce {n}",
        " | * ScanAllByLabel (n :Label1)",
        " | * Once",
        " * Produce {n}",
        " * ScanAllByLabel (n :Label2)",
        " * Once",
    ]

    explain_with_hint = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch(
            "EXPLAIN USING INDEX :Label1 MATCH (n:Label2) RETURN n UNION MATCH (n:Label1) RETURN n;"
        )
    ]

    assert explain_with_hint == expected_explain_with_hint


def test_union_applicable_in_both_branches(memgraph):
    memgraph.execute("FOREACH (i IN range(1, 50) | CREATE (n:Label1:Label2:Label3 {id: i}));")
    memgraph.execute("FOREACH (i IN range(1, 10) | CREATE (n:Label1:Label2 {id: i+50}));")
    memgraph.execute("CREATE INDEX ON :Label1;")
    memgraph.execute("CREATE INDEX ON :Label2;")
    memgraph.execute("CREATE INDEX ON :Label3;")

    expected_explain_with_hint = [
        " * Distinct",
        " * Union {n : n}",
        " |\\ ",
        " | * Produce {n}",
        " | * Filter (n :Label2:Label3)",
        " | * ScanAllByLabel (n :Label2)",
        " | * Once",
        " * Produce {n}",
        " * Filter (n :Label1:Label2)",
        " * ScanAllByLabel (n :Label1)",
        " * Once",
    ]

    explain_with_hint = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch(
            "EXPLAIN USING INDEX :Label1, :Label2 MATCH (n:Label1:Label2) RETURN n UNION MATCH (n:Label2:Label3) RETURN n;"
        )
    ]

    assert explain_with_hint == expected_explain_with_hint


def test_multiple_match_query(memgraph):
    memgraph.execute("FOREACH (i IN range(1, 50) | CREATE (n:Label1:Label2:Label3 {id: i}));")
    memgraph.execute("FOREACH (i IN range(1, 10) | CREATE (n:Label1:Label2 {id: i+50}));")
    memgraph.execute("CREATE INDEX ON :Label1;")
    memgraph.execute("CREATE INDEX ON :Label2;")
    memgraph.execute("CREATE INDEX ON :Label3;")

    # TODO: Fix this test since it has the filtering info wrong (filtering by label that's already indexed)
    expected_explain_with_hint = [
        " * Produce {n, m}",
        " * Cartesian {n : m}",
        " |\\ ",
        " | * Filter (m :Label2:Label3)",
        " | * ScanAllByLabel (m :Label2)",
        " | * Once",
        " * Filter (n :Label1:Label2), {n.id}",
        " * ScanAllByLabel (n :Label1)",
        " * Once",
    ]

    explain_with_hint = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch(
            "EXPLAIN USING INDEX :Label1, :Label2  MATCH (n:Label1:Label2) WHERE n.id = 1 MATCH (m:Label2:Label3) return n, m;"
        )
    ]

    assert explain_with_hint == expected_explain_with_hint


def test_nonexistent_label_index(memgraph):
    # In case of hinting at a nonexistent index, the query should execute without exceptions, and its output should be
    # the same as without that hint

    memgraph.execute("FOREACH (i IN range(1, 50) | CREATE (n:Label1:Label2 {id: i}));")
    memgraph.execute("FOREACH (i IN range(1, 10) | CREATE (n:Label2 {id: i+50}));")
    memgraph.execute("CREATE INDEX ON :Label1;")

    try:
        explain_no_hint = [
            row["QUERY PLAN"] for row in memgraph.execute_and_fetch("EXPLAIN MATCH (n:Label1:Label2) RETURN n;")
        ]

        explain_with_hint = [
            row["QUERY PLAN"]
            for row in memgraph.execute_and_fetch("EXPLAIN USING INDEX :Label2 MATCH (n:Label1:Label2) RETURN n;")
        ]

        assert explain_with_hint == explain_no_hint
    except mgclient.DatabaseError:
        assert False


def test_nonexistent_label_property_index(memgraph):
    # In case of hinting at a nonexistent index, the query should execute without exceptions, and its output should be
    # the same as without that hint

    memgraph.execute("FOREACH (i IN range(1, 100) | CREATE (n:Label {id1: i}));")
    memgraph.execute("FOREACH (i IN range(1, 50) | CREATE (n:Label {id2: i % 5}));")
    memgraph.execute("CREATE INDEX ON :Label(id2);")

    try:
        explain_no_hint = [
            row["QUERY PLAN"] for row in memgraph.execute_and_fetch("EXPLAIN MATCH (n:Label1:Label2) RETURN n;")
        ]

        explain_with_hint = [
            row["QUERY PLAN"]
            for row in memgraph.execute_and_fetch("EXPLAIN USING INDEX :Label(id1) MATCH (n:Label1:Label2) RETURN n;")
        ]

        assert explain_with_hint == explain_no_hint
    except mgclient.DatabaseError:
        assert False


def test_index_hint_on_expand(memgraph):
    # Prefer expanding from the node with the given hint even if estimator estimates higher cost for that plan

    memgraph.execute("FOREACH (i IN range(1, 1000) | CREATE (n:Label1 {id: i}));")
    memgraph.execute("FOREACH (i IN range(1, 10) | CREATE (n:Label2 {id: i}));")
    memgraph.execute("CREATE INDEX ON :Label1;")
    memgraph.execute("CREATE INDEX ON :Label2;")

    expected_explain_without_hint = [
        " * Produce {n, m}",
        " * Filter (n :Label1)",
        " * Expand (m)<-[anon1:rel]-(n)",
        " * ScanAllByLabel (m :Label2)",
        " * Once",
    ]

    expected_explain_with_hint = [
        " * Produce {n, m}",
        " * Filter (m :Label2)",
        " * Expand (n)-[anon1:rel]->(m)",
        " * ScanAllByLabel (n :Label1)",
        " * Once",
    ]

    explain_without_hint = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch("EXPLAIN MATCH (n:Label1)-[:rel]->(m:Label2) RETURN n, m;")
    ]

    explain_with_hint = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch(
            "EXPLAIN USING INDEX :Label1 MATCH (n:Label1)-[:rel]->(m:Label2) RETURN n, m;"
        )
    ]

    assert explain_without_hint == expected_explain_without_hint and explain_with_hint == expected_explain_with_hint


def test_vertex_property_index_hint_forces_scan(memgraph):
    """USING INDEX :(prop) forces vertex-property scan over label+property scan."""
    memgraph.execute("FOREACH (i IN range(1, 100) | CREATE (n:Label {val: i}));")
    memgraph.execute("CREATE INDEX ON :Label(val);")
    memgraph.execute("CREATE GLOBAL INDEX ON :(val);")

    plan_no_hint = [
        row["QUERY PLAN"] for row in memgraph.execute_and_fetch("EXPLAIN MATCH (n:Label) WHERE n.val = 1 RETURN n;")
    ]
    plan_with_hint = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch("EXPLAIN USING INDEX :(val) MATCH (n:Label) WHERE n.val = 1 RETURN n;")
    ]

    # Without hint, planner picks label+property index
    assert any("ScanAllByLabelProperties" in step for step in plan_no_hint)
    # With hint, planner picks vertex-property index
    assert any("ScanAllByVertexProperty" in step for step in plan_with_hint)


def test_vertex_property_index_hint_nonexistent_ignored(memgraph):
    """USING INDEX on a non-existent vertex-property index is silently ignored."""
    memgraph.execute("CREATE (:Node {x: 1});")

    # Should not crash — hint is ignored, planner falls back to ScanAll
    plan = [
        row["QUERY PLAN"]
        for row in memgraph.execute_and_fetch("EXPLAIN USING INDEX :(x) MATCH (n) WHERE n.x = 1 RETURN n;")
    ]
    assert any("ScanAll" in step for step in plan)


def test_vertex_property_index_hint_correctness(memgraph):
    """Query with vertex-property index hint returns correct results."""
    memgraph.execute("FOREACH (i IN range(1, 5) | CREATE (n:Label {val: i}));")
    memgraph.execute("CREATE GLOBAL INDEX ON :(val);")

    results = list(memgraph.execute_and_fetch("USING INDEX :(val) MATCH (n) WHERE n.val = 3 RETURN n.val AS v;"))
    assert len(results) == 1
    assert results[0]["v"] == 3


def _explain(memgraph, query):
    """EXPLAIN the query, failing the test (not erroring out) when the query is rejected."""
    try:
        return [row["QUERY PLAN"] for row in memgraph.execute_and_fetch(f"EXPLAIN {query}")]
    except mgclient.DatabaseError as error:
        assert False, f"EXPLAIN {query} was rejected instead of planned: {error}"


def test_per_match_index_hint(memgraph):
    """A USING INDEX hint placed at the MATCH it qualifies plans like the query-prefix form."""
    memgraph.execute("FOREACH (i IN range(1, 50) | CREATE (n:Label1:Label2 {id: i}));")
    memgraph.execute("FOREACH (i IN range(1, 10) | CREATE (n:Label2 {id: i+50}));")
    memgraph.execute("CREATE INDEX ON :Label1;")
    memgraph.execute("CREATE INDEX ON :Label2;")

    expected_explain_no_hint = [
        " * Produce {n}",
        " * Filter (n :Label1:Label2)",
        " * ScanAllByLabel (n :Label1)",
        " * Once",
    ]
    expected_explain_with_hint = [row.replace("(n :Label1)", "(n :Label2)") for row in expected_explain_no_hint]

    def explain(query):
        return _explain(memgraph, query)

    assert explain("MATCH (n:Label1:Label2) RETURN n;") == expected_explain_no_hint

    # Both spellings, after the pattern; the same query is explained twice to take the AST-cache clone path.
    per_match_after_pattern = [
        "MATCH (n:Label1:Label2) USING INDEX :Label2 RETURN n;",
        "MATCH (n:Label1:Label2) USING INDEX n:Label2 RETURN n;",
    ]
    for query in per_match_after_pattern:
        assert explain(query) == expected_explain_with_hint, query
        assert explain(query) == expected_explain_with_hint, query

    for query in (
        "MATCH (n:Label1:Label2) WHERE n.id >= 1 USING INDEX :Label2 RETURN n;",
        "MATCH (n:Label1:Label2) WHERE n.id >= 1 USING INDEX n:Label2 RETURN n;",
    ):
        plan = explain(query)
        assert any("ScanAllByLabel (n :Label2)" in step for step in plan), (query, plan)

    assert explain("USING INDEX n:Label2 MATCH (n:Label1:Label2) RETURN n;") == expected_explain_with_hint


def test_per_match_index_hint_ordering(memgraph):
    """The first applicable hint wins, and prefix and per-MATCH hints merge into one plan-wide hint set."""
    memgraph.execute("FOREACH (i IN range(1, 50) | CREATE (n:Label1:Label2:Label3 {id: i}));")
    memgraph.execute("CREATE INDEX ON :Label1;")
    memgraph.execute("CREATE INDEX ON :Label2;")
    memgraph.execute("CREATE INDEX ON :Label3;")

    def explain(query):
        return _explain(memgraph, query)

    per_match = explain("MATCH (n:Label2:Label3) USING INDEX :Label3, :Label2 RETURN n;")
    prefix = explain("USING INDEX :Label3, :Label2 MATCH (n:Label2:Label3) RETURN n;")
    assert per_match == prefix
    assert any("ScanAllByLabel (n :Label3)" in step for step in per_match)

    # A prefix hint that is not applicable does not stop the per-MATCH hint from being consumed.
    merged = explain("USING INDEX :Label1 MATCH (n:Label2:Label3) USING INDEX :Label3 RETURN n;")
    assert any("ScanAllByLabel (n :Label3)" in step for step in merged), merged


def test_subquery_index_hint(memgraph):
    """Hints inside a CALL body reach the plan of that body instead of being silently dropped."""
    memgraph.execute("FOREACH (i IN range(1, 50) | CREATE (n:Label1:Label2 {id: i}));")
    memgraph.execute("CREATE INDEX ON :Label1;")
    memgraph.execute("CREATE INDEX ON :Label2;")

    def explain(query):
        return _explain(memgraph, query)

    for query in (
        "CALL { USING INDEX :Label2 MATCH (n:Label1:Label2) RETURN n } RETURN n;",
        "CALL { MATCH (n:Label1:Label2) USING INDEX :Label2 RETURN n } RETURN n;",
    ):
        plan = explain(query)
        assert any("ScanAllByLabel (n :Label2)" in step for step in plan), (query, plan)


def test_union_right_branch_per_match_hint(memgraph):
    """A per-MATCH hint on the union's right branch plans like the same hint at the query prefix."""
    memgraph.execute("FOREACH (i IN range(1, 50) | CREATE (n:Label1:Label2 {id: i}));")
    memgraph.execute("CREATE INDEX ON :Label1;")
    memgraph.execute("CREATE INDEX ON :Label2;")

    def explain(query):
        return _explain(memgraph, query)

    per_match = explain("MATCH (n:Label1) RETURN n UNION MATCH (n:Label2) USING INDEX :Label2 RETURN n;")
    prefix = explain("USING INDEX :Label2 MATCH (n:Label1) RETURN n UNION MATCH (n:Label2) RETURN n;")
    assert per_match == prefix
    assert any("ScanAllByLabel (n :Label2)" in step for step in per_match)


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-rA"]))
