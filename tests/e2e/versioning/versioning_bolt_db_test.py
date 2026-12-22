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

# Bolt db="<database>@<branch>" pins every transaction to a branch. Needs --experimental-enabled=versioning and an
# enterprise license.

import sys

import pytest
from neo4j import GraphDatabase
from neo4j.exceptions import ClientError

URI = "bolt://localhost:7687"
NO_AUTH = ("", "")


@pytest.fixture
def driver():
    # One pooled connection, so every session below reuses the same server-side Bolt session.
    with GraphDatabase.driver(URI, auth=NO_AUTH, max_connection_pool_size=1) as drv:
        with drv.session(database="memgraph") as s:
            s.run("MATCH (n) DETACH DELETE n").consume()
            s.run("CREATE (:V {id: 1})").consume()
            s.run("CREATE BRANCH pinned").consume()
        yield drv
    with GraphDatabase.driver(URI, auth=NO_AUTH) as drv, drv.session(database="memgraph") as s:
        if "pinned" in [row["name"] for row in s.run("SHOW BRANCHES")]:
            s.run("DROP BRANCH pinned").consume()


def _count(session, label: str) -> int:
    return session.run(f"MATCH (n:{label}) RETURN count(n) AS c").single()["c"]


def test_pin_follows_each_request_on_a_pooled_connection(driver):
    with driver.session(database="memgraph@pinned") as s:
        s.run("CREATE (:OnBranch)").consume()
        s.execute_write(lambda tx: tx.run("CREATE (:InTx)").consume())
        assert _count(s, "InTx") == 1
        assert _count(s, "OnBranch") == 1
        assert _count(s, "V") == 1

    # The same server-side session now serves requests that name main, or no database at all.
    for kwargs in ({"database": "memgraph"}, {"database": "memgraph@main"}, {}):
        with driver.session(**kwargs) as s:
            assert _count(s, "OnBranch") == 0, kwargs
            assert _count(s, "InTx") == 0, kwargs


def test_unknown_branch_is_refused(driver):
    with driver.session(database="memgraph@missing") as s:
        with pytest.raises(ClientError, match="Branch 'missing' does not exist."):
            s.run("RETURN 1").consume()


def test_dropped_pinned_branch_is_not_followed_by_a_reconfigure(driver):
    with driver.session(database="memgraph@pinned") as s:
        s.run("RETURN 1").consume()
        with GraphDatabase.driver(URI, auth=NO_AUTH) as admin, admin.session(database="memgraph") as a:
            a.run("DROP BRANCH pinned").consume()
            a.run("CREATE BRANCH pinned").consume()
        # execute_read sends mode "r", so Configure runs again with the same name; it must not attach the new branch.
        with pytest.raises(ClientError, match="this connection stays on the dropped one"):
            s.execute_read(lambda tx: tx.run("MATCH (n:V) RETURN count(n)").consume())


def test_branch_part_needs_branch_use(driver):
    def run(database: str, query: str):
        # A fresh connection: privileges are read when a session logs in.
        with GraphDatabase.driver(URI, auth=("pin_user", "pw")) as user, user.session(database=database) as s:
            return s.run(query).single()[0]

    with GraphDatabase.driver(URI, auth=NO_AUTH) as admin, admin.session(database="memgraph") as a:
        # The first user gets every privilege; the second starts with none.
        a.run("CREATE USER pin_admin").consume()
        a.run("CREATE USER pin_user IDENTIFIED BY 'pw'").consume()
        try:
            with pytest.raises(ClientError, match="not authorized to use branches"):
                run("memgraph@pinned", "RETURN 1")
            assert run("memgraph@main", "RETURN 1") == 1
            for query, privilege in (
                ("USE BRANCH pinned", "BRANCH_USE"),
                ("USING BRANCH pinned RETURN 1", "BRANCH_USE"),
                ("CREATE BRANCH other", "BRANCH_EDIT"),
            ):
                match = rf"Missing privilege: {privilege}\. Ask your database administrator"
                with pytest.raises(ClientError, match=match):
                    run("memgraph", query)
            a.run("GRANT BRANCH_USE TO pin_user").consume()
            assert run("memgraph@pinned", "SHOW BRANCH") == "pinned"
        finally:
            a.run("DROP USER pin_user").consume()
            a.run("DROP USER pin_admin").consume()


def test_refused_pin_keeps_the_session_user(driver):
    with GraphDatabase.driver(URI, auth=NO_AUTH) as admin, admin.session(database="memgraph") as a:
        a.run("CREATE USER imp_admin IDENTIFIED BY 'pw'").consume()
        a.run("CREATE USER imp_target IDENTIFIED BY 'pw'").consume()
        a.run("GRANT BRANCH_USE TO imp_target").consume()
        a.run("GRANT IMPERSONATE_USER imp_target TO imp_admin").consume()
        a.run("CREATE PROFILE imp_one_session LIMIT SESSIONS 1").consume()
        a.run("SET PROFILE FOR imp_target TO imp_one_session").consume()
        try:
            with GraphDatabase.driver(URI, auth=("imp_admin", "pw"), max_connection_pool_size=1) as imp:
                with imp.session(database="memgraph@missing", impersonated_user="imp_target") as s:
                    with pytest.raises(ClientError, match="Branch 'missing' does not exist."):
                        s.run("RETURN 1").consume()
                # The refused request must not keep imp_target's only session on the idle pooled connection.
                with GraphDatabase.driver(URI, auth=("imp_target", "pw")) as t, t.session(database="memgraph") as s:
                    assert s.run("RETURN 1").single()[0] == 1
        finally:
            a.run("DROP USER imp_target").consume()
            a.run("DROP USER imp_admin").consume()
            a.run("DROP PROFILE imp_one_session").consume()


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-rA"]))
