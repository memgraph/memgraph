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

import mgclient
import pytest
from common import connect, execute_and_fetch_all

NODE_COUNT = 10
BATCH_SIZE = 3
# Ten changes in batches of three.
EXPECTED_BATCH_SIZES = [1, 3, 3, 3]

BATCHED_UPDATES = [
    f"MATCH (n:Person) CALL {{ WITH n SET n.updated = true }} IN TRANSACTIONS OF {BATCH_SIZE} ROWS",
    f"USING PERIODIC COMMIT {BATCH_SIZE} MATCH (n:Person) SET n.updated = true",
]

# The planner does not support DELETE under CALL { ... } IN TRANSACTIONS.
BATCHED_DELETE = f"USING PERIODIC COMMIT {BATCH_SIZE} MATCH (n:Person) DELETE n"


def create_people(cursor):
    execute_and_fetch_all(cursor, f"UNWIND range(1, {NODE_COUNT}) AS i CREATE (:Person {{id: i}})")


def trigger_log(cursor):
    return sorted(row[0] for row in execute_and_fetch_all(cursor, "MATCH (l:TriggerLog) RETURN l.events"))


@pytest.mark.parametrize("phase", ["BEFORE COMMIT", "AFTER COMMIT"])
@pytest.mark.parametrize("query", BATCHED_UPDATES)
def test_update_trigger_runs_once_per_batch(connect, phase, query):
    cursor = connect.cursor()
    create_people(cursor)
    execute_and_fetch_all(
        cursor,
        f"CREATE TRIGGER logger ON () UPDATE {phase} EXECUTE CREATE (:TriggerLog {{events: size(updatedVertices)}})",
    )

    execute_and_fetch_all(cursor, query)

    assert trigger_log(cursor) == EXPECTED_BATCH_SIZES


def test_after_commit_delete_trigger_sees_each_batch_deletions(connect):
    cursor = connect.cursor()
    create_people(cursor)
    execute_and_fetch_all(
        cursor,
        "CREATE TRIGGER logger ON () DELETE AFTER COMMIT EXECUTE CREATE (:TriggerLog {events: size(deletedVertices)})",
    )

    execute_and_fetch_all(cursor, BATCHED_DELETE)

    assert trigger_log(cursor) == EXPECTED_BATCH_SIZES


def test_before_commit_trigger_writes_land_in_their_batch(connect):
    cursor = connect.cursor()
    create_people(cursor)
    execute_and_fetch_all(
        cursor,
        "CREATE TRIGGER stamp ON () UPDATE BEFORE COMMIT EXECUTE "
        "UNWIND updatedVertices AS event "
        "WITH event WHERE event.key <> 'stamped' "
        "WITH DISTINCT event.vertex AS node SET node.stamped = true",
    )

    # The last batch (the node with the highest id) divides by zero. The batches before it are committed, each
    # with what its own trigger run stamped; a single run at the end of the query would stamp nothing.
    with pytest.raises(mgclient.DatabaseError):
        execute_and_fetch_all(
            cursor,
            "MATCH (n:Person) WITH n ORDER BY n.id "
            f"CALL {{ WITH n SET n.updated = 1 / ({NODE_COUNT} - n.id) }} IN TRANSACTIONS OF {BATCH_SIZE} ROWS",
        )

    updated, stamped = execute_and_fetch_all(
        cursor, "MATCH (n:Person) RETURN count(n.updated), count(CASE WHEN n.stamped THEN 1 END)"
    )[0]
    assert updated == NODE_COUNT - 1
    assert stamped == updated


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-rA"]))
