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

# A query a procedure runs through mgp_execute_query stays on the caller's branch. Needs
# --experimental-enabled=versioning and an enterprise license.

import contextlib
import sys

import pytest
from common import connect, execute_and_fetch_all
from neo4j import GraphDatabase


def _count(cursor, label: str) -> int:
    return execute_and_fetch_all(cursor, f"MATCH (n:{label}) RETURN count(n)")[0][0]


def _nested(cursor, query: str, prefix: str = "") -> list:
    rows = execute_and_fetch_all(cursor, f"{prefix}CALL nested_query.run('{query}') YIELD row RETURN row")
    return [row[0] for row in rows]


@pytest.fixture
def cursor():
    """A session with branch `b` forked from main (one :V vertex); the branch is dropped afterwards."""
    with contextlib.closing(connect()) as connection:
        cursor = connection.cursor()
        execute_and_fetch_all(cursor, "CREATE (:V)")
        execute_and_fetch_all(cursor, "CREATE BRANCH b")
        yield cursor
        execute_and_fetch_all(cursor, "USE BRANCH main")
        execute_and_fetch_all(cursor, "DROP BRANCH b")
        execute_and_fetch_all(cursor, "MATCH (n) DETACH DELETE n")


# (session branch, nested-query prefix, branch the nested CREATE lands on, branch a nested MATCH reads)
CASES = [
    ("b", "", "b", "b"),
    ("main", "USING BRANCH b ", "b", "b"),
    ("b", "USING BRANCH main ", "main", "main"),
]


@pytest.mark.parametrize("session, prefix, lands_on, reads", CASES)
def test_nested_query_runs_on_the_callers_branch(cursor, session, prefix, lands_on, reads):
    execute_and_fetch_all(cursor, "USING BRANCH b CREATE (:OnBranch)")
    execute_and_fetch_all(cursor, f"USE BRANCH {session}")

    on_branch = 1 if reads == "b" else 0
    assert _nested(cursor, "MATCH (n:OnBranch) RETURN count(n) AS c", prefix) == [{"c": on_branch}]
    _nested(cursor, "CREATE (:FromModule)", prefix)

    for branch in ("b", "main"):
        execute_and_fetch_all(cursor, f"USE BRANCH {branch}")
        assert _count(cursor, "FromModule") == (1 if branch == lands_on else 0)


def test_nested_query_of_a_bolt_pinned_caller_runs_on_the_pinned_branch(cursor):
    with GraphDatabase.driver("bolt://localhost:7687", auth=("", "")) as driver:
        with driver.session(database="memgraph@b") as session:
            session.run("CALL nested_query.run('CREATE (:FromModule)') YIELD row RETURN row").consume()

    for branch, expected in (("b", 1), ("main", 0)):
        execute_and_fetch_all(cursor, f"USE BRANCH {branch}")
        assert _count(cursor, "FromModule") == expected


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-rA"]))
