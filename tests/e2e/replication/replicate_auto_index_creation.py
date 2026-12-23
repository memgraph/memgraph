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

import os
import sys

import interactive_mg_runner
import pytest
from common import execute_and_fetch_all, get_logs_path
from mg_utils import mg_sleep_and_assert

interactive_mg_runner.SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
interactive_mg_runner.PROJECT_DIR = os.path.normpath(
    os.path.join(interactive_mg_runner.SCRIPT_DIR, "..", "..", "..", "..")
)
interactive_mg_runner.BUILD_DIR = os.path.normpath(os.path.join(interactive_mg_runner.PROJECT_DIR, "build"))
interactive_mg_runner.MEMGRAPH_BINARY = os.path.normpath(os.path.join(interactive_mg_runner.BUILD_DIR, "memgraph"))

BOLT_PORTS = {"main": 7687, "replica_1": 7688, "replica_2": 7689}
REPLICATION_PORTS = {"replica_1": 10001, "replica_2": 10002}
LOG_DIR = "replicate_auto_index_creation"
# every instance runs with the same flags, as a cluster would
FLAGS = [
    "--log-level=TRACE",
    "--storage-automatic-label-index-creation-enabled=true",
    "--storage-automatic-edge-type-index-creation-enabled=true",
    "--storage-properties-on-edges=true",
]


@pytest.fixture
def test_name(request):
    return request.node.name


@pytest.fixture(autouse=True)
def cleanup_after_test():
    yield
    interactive_mg_runner.kill_all(keep_directories=False)


def make_instances(test_name):
    def instance(name, setup_queries):
        return {
            "args": ["--bolt-port", f"{BOLT_PORTS[name]}", *FLAGS],
            "log_file": f"{get_logs_path(LOG_DIR, test_name)}/{name}.log",
            "setup_queries": setup_queries,
        }

    return {
        "replica_1": instance(
            "replica_1", [f"SET REPLICATION ROLE TO REPLICA WITH PORT {REPLICATION_PORTS['replica_1']};"]
        ),
        "replica_2": instance(
            "replica_2", [f"SET REPLICATION ROLE TO REPLICA WITH PORT {REPLICATION_PORTS['replica_2']};"]
        ),
        "main": instance(
            "main",
            [
                f"REGISTER REPLICA replica_1 SYNC TO '127.0.0.1:{REPLICATION_PORTS['replica_1']}';",
                f"REGISTER REPLICA replica_2 ASYNC TO '127.0.0.1:{REPLICATION_PORTS['replica_2']}';",
            ],
        ),
    }


def replica_statuses(cursor):
    return sorted((row[0], row[4]["memgraph"]["status"]) for row in execute_and_fetch_all(cursor, "SHOW REPLICAS;"))


def state(cursor):
    indexes = sorted(execute_and_fetch_all(cursor, "SHOW INDEX INFO;"))
    nodes = execute_and_fetch_all(cursor, "MATCH (n) RETURN count(n);")[0][0]
    return indexes, nodes


def test_replicas_with_auto_index_creation_stay_in_sync(connection, test_name):
    interactive_mg_runner.start_all(make_instances(test_name))
    main = connection(BOLT_PORTS["main"], "main").cursor()

    for i in range(5):
        execute_and_fetch_all(main, f"CREATE (:Label{i})-[:TYPE{i}]->(:Label{i});")
    # MAIN creates 5 label and 5 edge-type indexes in the background and replicates them
    mg_sleep_and_assert(10, lambda: len(state(main)[0]))
    # a later write still reaches the replicas
    execute_and_fetch_all(main, "CREATE (:Label0)-[:TYPE0]->(:Label0);")

    mg_sleep_and_assert([("replica_1", "ready"), ("replica_2", "ready")], lambda: replica_statuses(main))
    expected = state(main)
    for name in ["replica_1", "replica_2"]:
        replica = connection(BOLT_PORTS[name], "replica").cursor()
        mg_sleep_and_assert(expected, lambda: state(replica))


def test_promoted_replica_creates_auto_indexes(connection, test_name):
    instances = make_instances(test_name)
    interactive_mg_runner.start_all(instances)
    main = connection(BOLT_PORTS["main"], "main").cursor()
    execute_and_fetch_all(main, "CREATE (:Label0)-[:TYPE0]->(:Label0);")
    mg_sleep_and_assert(2, lambda: len(state(main)[0]))
    mg_sleep_and_assert([("replica_1", "ready"), ("replica_2", "ready")], lambda: replica_statuses(main))

    interactive_mg_runner.kill(instances, "main")
    new_main = connection(BOLT_PORTS["replica_1"], "main").cursor()
    execute_and_fetch_all(new_main, "SET REPLICATION ROLE TO MAIN;")
    execute_and_fetch_all(new_main, "CREATE (:Label1)-[:TYPE1]->(:Label1);")
    # the new MAIN creates indexes for its own writes
    mg_sleep_and_assert(4, lambda: len(state(new_main)[0]))


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-rA"]))
