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

# Without --experimental-enabled=versioning '@' is an ordinary character in a database name. Needs an enterprise license
# (multi-tenancy).

import sys

import pytest
from neo4j import GraphDatabase
from neo4j.exceptions import ClientError

URI = "bolt://localhost:7687"
NO_AUTH = ("", "")


@pytest.fixture
def admin():
    with GraphDatabase.driver(URI, auth=NO_AUTH) as drv, drv.session(database="memgraph") as s:
        yield s


def test_at_in_a_database_name_is_an_ordinary_character(admin):
    admin.run("CREATE DATABASE `a@b`").consume()
    try:
        with GraphDatabase.driver(URI, auth=NO_AUTH) as drv, drv.session(database="a@b") as s:
            assert s.run("SHOW DATABASE").single()[0] == "a@b"
    finally:
        admin.run("DROP DATABASE `a@b` FORCE").consume()


DISABLED = "Graph versioning is disabled. Start Memgraph with --experimental-enabled=versioning to use branch queries."


def test_branch_queries_are_disabled_before_the_privilege():
    with GraphDatabase.driver(URI, auth=NO_AUTH) as anonymous, anonymous.session(database="memgraph") as a:
        a.run("CREATE USER adm IDENTIFIED BY 'pw'").consume()
        a.run("GRANT ALL PRIVILEGES TO adm").consume()
        a.run("CREATE USER u IDENTIFIED BY 'pw'").consume()
        a.run("GRANT MATCH TO u").consume()
    try:
        # A fresh connection: privileges are read when a session logs in.
        with GraphDatabase.driver(URI, auth=("u", "pw")) as user, user.session(database="memgraph") as s:
            for query in (
                "CREATE BRANCH z",
                "USE BRANCH z",
                "SHOW BRANCHES",
                "DROP BRANCH z",
                "USING BRANCH z MATCH (n) RETURN n",
            ):
                with pytest.raises(ClientError) as error:
                    s.run(query).consume()
                assert error.value.message == DISABLED, query
    finally:
        # Dropping the last user brings anonymous access back for the other tests in this file.
        with GraphDatabase.driver(URI, auth=("adm", "pw")) as admin, admin.session(database="memgraph") as a:
            a.run("DROP USER u").consume()
            a.run("DROP USER adm").consume()


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-rA"]))
