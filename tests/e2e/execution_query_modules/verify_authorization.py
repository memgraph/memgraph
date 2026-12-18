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

import sys

import pytest
from common import connect, execute_and_fetch_all, has_n_result_row
from mgclient import DatabaseError


@pytest.fixture(autouse=True)
def connection():
    connection = connect(username="admin", password="test")
    yield connection
    cursor = connection.cursor()
    execute_and_fetch_all(cursor, "MATCH (n) DETACH DELETE n")


def test_read_is_refused_without_match_privilege(connection):
    execute_and_fetch_all(connection.cursor(), "CREATE (:Node)")
    cursor = connect(username="user", password="test").cursor()

    with pytest.raises(DatabaseError):
        execute_and_fetch_all(
            cursor, "CALL execution_module.execute_fetch_results('MATCH (n) RETURN n') YIELD output RETURN output"
        )


def test_write_is_refused_without_create_privilege(connection):
    cursor = connect(username="user", password="test").cursor()

    with pytest.raises(DatabaseError):
        execute_and_fetch_all(
            cursor, "CALL execution_module.execute_fetch_result_count('CREATE (:Node)') YIELD output RETURN output"
        )

    assert has_n_result_row(connection.cursor(), "MATCH (n) RETURN n", 0)


def test_grant_is_refused_without_auth_privilege():
    cursor = connect(username="user", password="test").cursor()

    with pytest.raises(DatabaseError):
        execute_and_fetch_all(
            cursor,
            "CALL execution_module.execute_fetch_result_count('GRANT ALL PRIVILEGES TO user') YIELD output RETURN output",
        )

    with pytest.raises(DatabaseError):
        execute_and_fetch_all(connect(username="user", password="test").cursor(), "MATCH (n) RETURN n")


def test_read_runs_with_match_privilege(connection):
    execute_and_fetch_all(connection.cursor(), "FOREACH (i in range(1, 10) | CREATE (:Node))")
    cursor = connect(username="reader", password="test").cursor()

    result = list(
        execute_and_fetch_all(
            cursor,
            "CALL execution_module.execute_fetch_results('MATCH (n) RETURN count(n) as cnt') YIELD output RETURN output",
        )
    )

    assert len(result) == 1
    assert result[0][0]["cnt"] == 10


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-rA"]))
