# Copyright 2022 Memgraph Ltd.
#
# Use of this software is governed by the Business Source License
# included in the file licenses/BSL.txt; by using this file, you agree to be bound by the terms of the Business Source
# License, and you may not use this file except in compliance with the Business Source License.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0, included in the file
# licenses/APL.txt.

import concurrent.futures
import os
import re
import subprocess
import sys
import time
import urllib.request
from functools import partial

import interactive_mg_runner
import pytest
from common import (
    connect,
    execute_and_fetch_all,
    find_instance_and_assert_instances,
    get_data_path,
    get_logs_path,
    get_vertex_count,
    has_leader,
    has_main,
    show_instances,
    show_replicas,
    update_tuple_value,
    wait_until_main_writeable,
)
from mg_utils import (
    mg_sleep_and_assert,
    mg_sleep_and_assert_collection,
    mg_sleep_and_assert_eval_function,
    mg_sleep_and_assert_multiple,
    mg_sleep_and_assert_until_role_change,
    wait_for_status_change,
)

interactive_mg_runner.SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
interactive_mg_runner.PROJECT_DIR = os.path.normpath(
    os.path.join(interactive_mg_runner.SCRIPT_DIR, "..", "..", "..", "..")
)
interactive_mg_runner.BUILD_DIR = os.path.normpath(os.path.join(interactive_mg_runner.PROJECT_DIR, "build"))
interactive_mg_runner.MEMGRAPH_BINARY = os.path.normpath(os.path.join(interactive_mg_runner.BUILD_DIR, "memgraph"))

file = "distributed_coords"


@pytest.fixture
def test_name(request):
    return request.node.name


def get_instances_description_no_setup(test_name: str):
    return {
        "instance_1": {
            "args": [
                "--bolt-port",
                "7687",
                "--log-level",
                "TRACE",
                "--management-port",
                "10011",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/instance_1.log",
            "data_directory": f"{get_data_path(file, test_name)}/instance_1",
            "setup_queries": [],
        },
        "instance_2": {
            "args": [
                "--bolt-port",
                "7688",
                "--log-level",
                "TRACE",
                "--management-port",
                "10012",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/instance_2.log",
            "data_directory": f"{get_data_path(file, test_name)}/instance_2",
            "setup_queries": [],
        },
        "instance_3": {
            "args": [
                "--bolt-port",
                "7689",
                "--log-level",
                "TRACE",
                "--management-port",
                "10013",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/instance_3.log",
            "data_directory": f"{get_data_path(file, test_name)}/instance_3",
            "setup_queries": [],
        },
        "coordinator_1": {
            "args": [
                "--bolt-port",
                "7690",
                "--log-level=TRACE",
                "--coordinator-id=1",
                "--metrics-port=9095",
                "--coordinator-port=10111",
                "--management-port=10121",
                "--coordinator-hostname",
                "localhost",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/coordinator_1.log",
            "data_directory": f"{get_data_path(file, test_name)}/coordinator_1",
            "setup_queries": [],
        },
        "coordinator_2": {
            "args": [
                "--bolt-port",
                "7691",
                "--log-level=TRACE",
                "--coordinator-id=2",
                "--metrics-port=9096",
                "--coordinator-port=10112",
                "--management-port=10122",
                "--coordinator-hostname",
                "localhost",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/coordinator_2.log",
            "data_directory": f"{get_data_path(file, test_name)}/coordinator_2",
            "setup_queries": [],
        },
        "coordinator_3": {
            "args": [
                "--bolt-port",
                "7692",
                "--log-level=TRACE",
                "--coordinator-id=3",
                "--metrics-port=9097",
                "--coordinator-port=10113",
                "--management-port=10123",
                "--coordinator-hostname",
                "localhost",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/coordinator_3.log",
            "data_directory": f"{get_data_path(file, test_name)}/coordinator_3",
            "setup_queries": [],
        },
    }


RAFT_GAUGE = re.compile(r"^memgraph_raft_(\w+) (\S+)$", re.MULTILINE)
RAFT_FOLLOWER = re.compile(r'^memgraph_raft_follower_lag_entries\{mg_instance="(\w+)"\}', re.MULTILINE)
RAFT_LAG = re.compile(r'^memgraph_raft_follower_lag_entries\{mg_instance="(\w+)"\} (\S+)$', re.MULTILINE)


def raft_gauges(port):
    with urllib.request.urlopen(f"http://localhost:{port}/metrics") as response:
        return {name: float(value) for name, value in RAFT_GAUGE.findall(response.read().decode("utf-8"))}


def get_default_setup_queries():
    return [
        "ADD COORDINATOR 1 WITH CONFIG {'bolt_server': 'localhost:7690', 'coordinator_server': 'localhost:10111', 'management_server': 'localhost:10121'}",
        "ADD COORDINATOR 2 WITH CONFIG {'bolt_server': 'localhost:7691', 'coordinator_server': 'localhost:10112', 'management_server': 'localhost:10122'}",
        "ADD COORDINATOR 3 WITH CONFIG {'bolt_server': 'localhost:7692', 'coordinator_server': 'localhost:10113', 'management_server': 'localhost:10123'}",
        "REGISTER INSTANCE instance_1 WITH CONFIG {'bolt_server': 'localhost:7687', 'management_server': 'localhost:10011', 'replication_server': 'localhost:10001'};",
        "REGISTER INSTANCE instance_2 WITH CONFIG {'bolt_server': 'localhost:7688', 'management_server': 'localhost:10012', 'replication_server': 'localhost:10002'};",
        "REGISTER INSTANCE instance_3 WITH CONFIG {'bolt_server': 'localhost:7689', 'management_server': 'localhost:10013', 'replication_server': 'localhost:10003'};",
        "SET INSTANCE instance_3 TO MAIN",
    ]


def get_mixed_cluster_setup_queries():
    return [
        "ADD COORDINATOR 1 WITH CONFIG {'bolt_server': 'localhost:7690', 'coordinator_server': 'localhost:10111', 'management_server': 'localhost:10121'}",
        "ADD COORDINATOR 2 WITH CONFIG {'bolt_server': 'localhost:7691', 'coordinator_server': 'localhost:10112', 'management_server': 'localhost:10122'}",
        "ADD COORDINATOR 3 WITH CONFIG {'bolt_server': 'localhost:7692', 'coordinator_server': 'localhost:10113', 'management_server': 'localhost:10123'}",
        "REGISTER INSTANCE instance_1 AS ASYNC WITH CONFIG {'bolt_server': 'localhost:7687', 'management_server': 'localhost:10011', 'replication_server': 'localhost:10001'};",
        "REGISTER INSTANCE instance_2 WITH CONFIG {'bolt_server': 'localhost:7688', 'management_server': 'localhost:10012', 'replication_server': 'localhost:10002'};",
        "REGISTER INSTANCE instance_3 WITH CONFIG {'bolt_server': 'localhost:7689', 'management_server': 'localhost:10013', 'replication_server': 'localhost:10003'};",
        "SET INSTANCE instance_3 TO MAIN",
    ]


def get_instances_description_no_setup_4_coords(test_name: str):
    return {
        "instance_1": {
            "args": [
                "--bolt-port",
                "7687",
                "--log-level",
                "TRACE",
                "--management-port",
                "10011",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/instance_1.log",
            "data_directory": f"{get_data_path(file, test_name)}/instance_1",
            "setup_queries": [],
        },
        "instance_2": {
            "args": [
                "--bolt-port",
                "7688",
                "--log-level",
                "TRACE",
                "--management-port",
                "10012",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/instance_2.log",
            "data_directory": f"{get_data_path(file, test_name)}/instance_2",
            "setup_queries": [],
        },
        "instance_3": {
            "args": [
                "--bolt-port",
                "7689",
                "--log-level",
                "TRACE",
                "--management-port",
                "10013",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/instance_3.log",
            "data_directory": f"{get_data_path(file, test_name)}/instance_3",
            "setup_queries": [],
        },
        "coordinator_1": {
            "args": [
                "--bolt-port",
                "7690",
                "--log-level=TRACE",
                "--coordinator-id=1",
                "--coordinator-port=10111",
                "--coordinator-hostname",
                "localhost",
                "--management-port=10121",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/coordinator_1.log",
            "data_directory": f"{get_data_path(file, test_name)}/coordinator_1",
            "setup_queries": [],
        },
        "coordinator_2": {
            "args": [
                "--bolt-port",
                "7691",
                "--log-level=TRACE",
                "--coordinator-id=2",
                "--coordinator-port=10112",
                "--coordinator-hostname",
                "localhost",
                "--management-port=10122",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/coordinator_2.log",
            "data_directory": f"{get_data_path(file, test_name)}/coordinator_2",
            "setup_queries": [],
        },
        "coordinator_3": {
            "args": [
                "--bolt-port",
                "7692",
                "--log-level=TRACE",
                "--coordinator-id=3",
                "--coordinator-port=10113",
                "--coordinator-hostname",
                "localhost",
                "--management-port=10123",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/coordinator_3.log",
            "data_directory": f"{get_data_path(file, test_name)}/coordinator_3",
            "setup_queries": [],
        },
        "coordinator_4": {
            "args": [
                "--bolt-port",
                "7693",
                "--log-level=TRACE",
                "--coordinator-id=4",
                "--coordinator-port=10114",
                "--coordinator-hostname",
                "localhost",
                "--management-port=10124",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/coordinator_4.log",
            "data_directory": f"{get_data_path(file, test_name)}/coordinator_4",
            "setup_queries": [],
        },
    }


@pytest.fixture(autouse=True)
def cleanup_after_test():
    # Run the test
    yield
    # Stop + delete directories after running the test
    interactive_mg_runner.kill_all(keep_directories=False)


def test_main_cannot_connect(test_name):
    inner_instances_description = get_instances_description_no_setup(test_name=test_name)

    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)

    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    interactive_mg_runner.kill(inner_instances_description, "instance_1")

    main_cursor = connect(host="localhost", port=7689).cursor()
    # A SYNC replica the main cannot connect to does not fail the write: the transaction commits on the main and
    # the unreachable replica is reported through a notification instead.
    execute_and_fetch_all(main_cursor, "create ()")
    assert execute_and_fetch_all(main_cursor, "MATCH (n) RETURN count(n);")[0][0] == 1

    # instance_2, the SYNC replica that is still up, received the same commit: only the unreachable instance_1
    # missed it.
    instance_2_cursor = connect(host="localhost", port=7688).cursor()
    assert execute_and_fetch_all(instance_2_cursor, "MATCH (n) RETURN count(n);")[0][0] == 1

    interactive_mg_runner.kill(inner_instances_description, "instance_2")

    main_cursor = connect(host="localhost", port=7689).cursor()
    execute_and_fetch_all(main_cursor, "create ()")
    assert execute_and_fetch_all(main_cursor, "MATCH (n) RETURN count(n);")[0][0] == 2


def test_global_edge_index_drop_replication(test_name):
    inner_instances_description = get_instances_description_no_setup(test_name=test_name)

    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)

    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    interactive_mg_runner.kill(inner_instances_description, "instance_1")

    instance_3_cursor = connect(host="localhost", port=7689).cursor()

    # instance_1 is a down SYNC replica; every one of these still commits on the main and is only reported
    # through a notification.
    execute_and_fetch_all(instance_3_cursor, "create global edge index on :(id)")
    execute_and_fetch_all(instance_3_cursor, "create (n:Test {id: 1})")
    execute_and_fetch_all(instance_3_cursor, "drop global edge index on :(id)")

    # The main holds the vertex and no index; the down replica converges to that state once restarted below.
    assert get_vertex_count(instance_3_cursor) == 1

    interactive_mg_runner.start(inner_instances_description, "instance_1")
    instance_1_cursor = connect(host="localhost", port=7687).cursor()
    mg_sleep_and_assert(1, partial(get_vertex_count, instance_1_cursor))

    def get_num_indices(cursor):
        return len(execute_and_fetch_all(cursor, "show index info"))

    mg_sleep_and_assert(0, partial(get_num_indices, instance_1_cursor))


def raft_followers(port):
    """Coordinators the given coordinator reports follower lag for; only the leader reports any."""
    with urllib.request.urlopen(f"http://localhost:{port}/metrics") as response:
        return set(RAFT_FOLLOWER.findall(response.read().decode("utf-8")))


def test_raft_term_rises_when_the_leader_dies(test_name):
    inner_instances_description = get_instances_description_no_setup(test_name=test_name)
    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)
    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)
    term_before = raft_gauges(9097).get("term")
    assert term_before is not None
    assert raft_followers(9097) == {"coordinator_1", "coordinator_2"}

    interactive_mg_runner.kill(inner_instances_description, "coordinator_3", keep_directories=False)

    def new_leader_elected(gauges):
        return all(g.get("term", 0) > term_before and g.get("has_leader") == 1 for g in gauges.values())

    mg_sleep_and_assert_eval_function(new_leader_elected, lambda: {port: raft_gauges(port) for port in (9095, 9096)})

    def only_new_leader_reports_the_other_survivor(followers):
        reporters = [name for name, reported in followers.items() if reported]
        return len(reporters) == 1 and (followers.keys() - set(reporters)) <= followers[reporters[0]]

    mg_sleep_and_assert_eval_function(
        only_new_leader_reports_the_other_survivor,
        lambda: {"coordinator_1": raft_followers(9095), "coordinator_2": raft_followers(9096)},
    )


def raft_lag(port):
    """Log entries each follower is behind, as the given coordinator reports them."""
    with urllib.request.urlopen(f"http://localhost:{port}/metrics") as response:
        return {name: float(lag) for name, lag in RAFT_LAG.findall(response.read().decode("utf-8"))}


def test_raft_follower_lag_grows_while_a_follower_is_down(test_name):
    inner_instances_description = get_instances_description_no_setup(test_name=test_name)
    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)
    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    setup_queries = get_default_setup_queries()
    for query in setup_queries:
        execute_and_fetch_all(coord_cursor_3, query)
    caught_up = {"coordinator_1": 0.0, "coordinator_2": 0.0}
    mg_sleep_and_assert(caught_up, partial(raft_lag, 9097))

    interactive_mg_runner.kill(inner_instances_description, "coordinator_1", keep_directories=True)
    # Two of three coordinators are a majority, so both changes commit and append to the log.
    execute_and_fetch_all(coord_cursor_3, "UNREGISTER INSTANCE instance_1;")
    execute_and_fetch_all(coord_cursor_3, setup_queries[3])
    mg_sleep_and_assert_eval_function(
        lambda lag: lag.get("coordinator_1", 0) > 0 and lag.get("coordinator_2") == 0, partial(raft_lag, 9097)
    )

    interactive_mg_runner.start(inner_instances_description, "coordinator_1")
    mg_sleep_and_assert(caught_up, partial(raft_lag, 9097))


def test_leadership_change(test_name):
    inner_instances_description = get_instances_description_no_setup(test_name=test_name)

    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)

    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    interactive_mg_runner.kill(inner_instances_description, "coordinator_3")

    coord_cursor_1 = connect(host="localhost", port=7690).cursor()
    coord_cursor_2 = connect(host="localhost", port=7691).cursor()

    leader_data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "down", "follower"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]

    leader_name = find_instance_and_assert_instances(
        instance_role="leader", num_coordinators=3, coord_ids_to_skip_validation={3}
    )

    leader_data = update_tuple_value(leader_data, leader_name, 0, -1, "leader")

    mg_sleep_and_assert(leader_data, partial(show_instances, coord_cursor_1), time_between_attempt=3)
    mg_sleep_and_assert(leader_data, partial(show_instances, coord_cursor_2), time_between_attempt=3)

    interactive_mg_runner.start(inner_instances_description, "coordinator_3")


def test_even_number_coords(test_name):
    # Goal is to check that nothing gets broken on even number of coords when 2 coords are down
    # 1. Start all instances.
    # 2. Check that all instances are up and that one of the instances is a main.
    # 3. Demote the main instance.
    # 4. Kill two coordinators.
    # 5. Wait for leader to become follower
    # 6. Bring back up two coordinators.
    # 7. Find leader
    # 8.

    # 1
    inner_instances_description = get_instances_description_no_setup_4_coords(test_name=test_name)

    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)

    setup_queries = [
        "ADD COORDINATOR 1 WITH CONFIG {'bolt_server': 'localhost:7690', 'coordinator_server': 'localhost:10111', 'management_server': 'localhost:10121'}",
        "ADD COORDINATOR 2 WITH CONFIG {'bolt_server': 'localhost:7691', 'coordinator_server': 'localhost:10112', 'management_server': 'localhost:10122'}",
        "ADD COORDINATOR 3 WITH CONFIG {'bolt_server': 'localhost:7692', 'coordinator_server': 'localhost:10113', 'management_server': 'localhost:10123'}",
        "ADD COORDINATOR 4 WITH CONFIG {'bolt_server': 'localhost:7693', 'coordinator_server': 'localhost:10114', 'management_server': 'localhost:10124'}",
        "REGISTER INSTANCE instance_1 WITH CONFIG {'bolt_server': 'localhost:7687', 'management_server': 'localhost:10011', 'replication_server': 'localhost:10001'};",
        "REGISTER INSTANCE instance_2 WITH CONFIG {'bolt_server': 'localhost:7688', 'management_server': 'localhost:10012', 'replication_server': 'localhost:10002'};",
        "REGISTER INSTANCE instance_3 WITH CONFIG {'bolt_server': 'localhost:7689', 'management_server': 'localhost:10013', 'replication_server': 'localhost:10003'};",
        "SET INSTANCE instance_3 TO MAIN",
    ]

    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    for query in setup_queries:
        execute_and_fetch_all(coord_cursor_3, query)

    # 2
    coord_cursor_3 = connect(host="localhost", port=7692).cursor()

    leader_data_original = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("coordinator_4", "localhost:7693", "localhost:10114", "localhost:10124", "up", "follower"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]

    mg_sleep_and_assert(leader_data_original, partial(show_instances, coord_cursor_3))

    instance_3_cursor = connect(host="localhost", port=7689).cursor()

    replicas = [
        (
            "instance_1",
            "localhost:10001",
            "sync",
            {"behind": None, "status": "ready", "ts": 0},
            {"memgraph": {"behind": 0, "status": "ready", "ts": 0}},
        ),
        (
            "instance_2",
            "localhost:10002",
            "sync",
            {"behind": None, "status": "ready", "ts": 0},
            {"memgraph": {"behind": 0, "status": "ready", "ts": 0}},
        ),
    ]
    mg_sleep_and_assert_collection(replicas, partial(show_replicas, instance_3_cursor))

    # 3

    execute_and_fetch_all(
        coord_cursor_3,
        "DEMOTE INSTANCE instance_3",
    )

    leader_data_demoted = leader_data_original.copy()
    leader_data_demoted = update_tuple_value(leader_data_demoted, "instance_3", 0, -1, "replica")

    mg_sleep_and_assert(leader_data_demoted, partial(show_instances, coord_cursor_3))

    mg_sleep_and_assert_until_role_change(
        lambda: execute_and_fetch_all(instance_3_cursor, "SHOW REPLICATION ROLE;")[0][0], "replica"
    )

    # 4
    interactive_mg_runner.kill(inner_instances_description, "coordinator_1")
    interactive_mg_runner.kill(inner_instances_description, "coordinator_2")

    # 5

    with pytest.raises(Exception) as e:
        execute_and_fetch_all(coord_cursor_3, "SET INSTANCE instance_3 TO MAIN;")

    assert "Writing to Raft log failed. Please retry the operation." in str(e.value)

    # Without a quorum there is no leader to forward the read to, so nothing is reported.
    mg_sleep_and_assert([], partial(show_instances, coord_cursor_3))

    # 6
    interactive_mg_runner.start(inner_instances_description, "coordinator_1")
    interactive_mg_runner.start(inner_instances_description, "coordinator_2")

    # 7

    leader_data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "follower"),
        ("coordinator_4", "localhost:7693", "localhost:10114", "localhost:10124", "up", "follower"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]

    leader_coord_instance_3_demoted = find_instance_and_assert_instances(instance_role="leader", num_coordinators=3)

    assert leader_coord_instance_3_demoted is not None, "Leader not found"

    leader_data = update_tuple_value(leader_data, leader_coord_instance_3_demoted, 0, -1, "leader")

    mg_sleep_and_assert_eval_function(has_main, partial(show_instances, coord_cursor_3))


def test_old_main_comes_back_on_new_leader_as_replica(test_name):
    # 1. Start all instances.
    # 2. Kill the main instance
    # 3. Kill the leader
    # 4. Start the old main instance
    # 5. Run SHOW INSTANCES on the new leader and check that the old main instance is registered as a replica
    # 6. Start again previous leader

    inner_instances_description = get_instances_description_no_setup(test_name=test_name)

    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)

    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    interactive_mg_runner.kill(inner_instances_description, "coordinator_3")
    interactive_mg_runner.kill(inner_instances_description, "instance_3")

    coord_cursor_1 = connect(host="localhost", port=7690).cursor()
    coord_cursor_2 = connect(host="localhost", port=7691).cursor()

    # Wait until failover happens
    wait_for_status_change(partial(show_instances, coord_cursor_1), {"instance_1", "instance_2"}, "main")
    wait_for_status_change(partial(show_instances, coord_cursor_1), {"instance_3"}, "replica")

    # Both instance_1 and instance_2 could become main depending on the order of pings in the system.
    # Both coordinator_1 and coordinator_2 could become leader depending on the NuRaft election.
    leader_data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "down", "follower"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "down", "replica"),
    ]

    leader_instance_3_down = find_instance_and_assert_instances(
        instance_role="leader", num_coordinators=3, coord_ids_to_skip_validation={3}
    )
    main_instance_3_down = find_instance_and_assert_instances(
        instance_role="main", num_coordinators=3, coord_ids_to_skip_validation={3}
    )

    leader_data = update_tuple_value(leader_data, leader_instance_3_down, 0, -1, "leader")
    leader_data = update_tuple_value(leader_data, main_instance_3_down, 0, -1, "main")

    def get_show_instances_to_coord(leader_instance):
        show_instances_mapping = {
            "coordinator_1": partial(show_instances, coord_cursor_1),
            "coordinator_2": partial(show_instances, coord_cursor_2),
        }

        return show_instances_mapping.get(leader_instance)

    all_live_coords = ["coordinator_1", "coordinator_2"]

    for coord in all_live_coords:
        mg_sleep_and_assert(leader_data, get_show_instances_to_coord(coord))

    interactive_mg_runner.start(inner_instances_description, "instance_3")

    coordinator_leader_instance = find_instance_and_assert_instances(
        instance_role="leader", num_coordinators=3, coord_ids_to_skip_validation={3}
    )
    main_instance_id_instance_3_start = find_instance_and_assert_instances(
        instance_role="main", num_coordinators=3, coord_ids_to_skip_validation={3}
    )

    assert (
        main_instance_id_instance_3_start == main_instance_3_down
    ), f"Main is not {main_instance_3_down} but {main_instance_id_instance_3_start}"
    assert (
        coordinator_leader_instance == leader_instance_3_down
    ), f"Leader is not same as before {leader_instance_3_down}, but {coordinator_leader_instance}"

    coord_leader_data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "down", "follower"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "replica"),
    ]

    coord_leader_data = update_tuple_value(coord_leader_data, coordinator_leader_instance, 0, -1, "leader")
    coord_leader_data = update_tuple_value(coord_leader_data, main_instance_id_instance_3_start, 0, -1, "main")

    mg_sleep_and_assert(coord_leader_data, get_show_instances_to_coord(coordinator_leader_instance))

    def connect_to_main_instance():
        assert main_instance_id_instance_3_start is not None

        port_mapping = {"instance_1": 7687, "instance_2": 7688, "instance_3": 7689}

        assert (
            main_instance_id_instance_3_start in port_mapping
        ), f"Main is not in mappings, but main is {main_instance_id_instance_3_start}"

        main_instance_port = port_mapping.get(main_instance_id_instance_3_start)

        if main_instance_port is not None:
            return connect(host="localhost", port=main_instance_port).cursor()

        return None

    new_main_cursor = connect_to_main_instance()
    assert new_main_cursor is not None, "Main cursor is not found!"

    replicas = [
        (
            "instance_1",
            "localhost:10001",
            "sync",
            {"ts": 0, "behind": None, "status": "ready"},
            {"memgraph": {"ts": 0, "behind": 0, "status": "ready"}},
        ),
        (
            "instance_2",
            "localhost:10002",
            "sync",
            {"ts": 0, "behind": None, "status": "ready"},
            {"memgraph": {"ts": 0, "behind": 0, "status": "ready"}},
        ),
        (
            "instance_3",
            "localhost:10003",
            "sync",
            {"ts": 0, "behind": None, "status": "ready"},
            {"memgraph": {"ts": 0, "behind": 0, "status": "ready"}},
        ),
    ]
    replicas = [replica for replica in replicas if replica[0] != main_instance_id_instance_3_start]
    mg_sleep_and_assert_collection(replicas, partial(show_replicas, new_main_cursor))

    execute_and_fetch_all(new_main_cursor, "CREATE (n:Node {name: 'node'})")

    replica_2_cursor = connect(host="localhost", port=7688).cursor()
    replica_3_cursor = connect(host="localhost", port=7689).cursor()

    mg_sleep_and_assert(1, partial(get_vertex_count, replica_2_cursor))
    mg_sleep_and_assert(1, partial(get_vertex_count, replica_3_cursor))

    interactive_mg_runner.start(inner_instances_description, "coordinator_3")


def test_distributed_automatic_failover(test_name):
    inner_instances_description = get_instances_description_no_setup(test_name=test_name)

    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)

    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    main_cursor = connect(host="localhost", port=7689).cursor()
    expected_data_on_main = [
        (
            "instance_1",
            "localhost:10001",
            "sync",
            {"ts": 0, "behind": None, "status": "ready"},
            {"memgraph": {"ts": 0, "behind": 0, "status": "ready"}},
        ),
        (
            "instance_2",
            "localhost:10002",
            "sync",
            {"ts": 0, "behind": None, "status": "ready"},
            {"memgraph": {"ts": 0, "behind": 0, "status": "ready"}},
        ),
    ]

    mg_sleep_and_assert_collection(expected_data_on_main, partial(show_replicas, main_cursor))

    interactive_mg_runner.kill(inner_instances_description, "instance_3")

    coord_cursor = connect(host="localhost", port=7692).cursor()

    expected_data_on_coord = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "main"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "down", "replica"),
    ]

    mg_sleep_and_assert(expected_data_on_coord, partial(show_instances, coord_cursor))

    new_main_cursor = connect(host="localhost", port=7687).cursor()

    expected_data_on_new_main = [
        (
            "instance_2",
            "localhost:10002",
            "sync",
            {"ts": 0, "behind": None, "status": "ready"},
            {"memgraph": {"ts": 0, "behind": 0, "status": "ready"}},
        ),
        (
            "instance_3",
            "localhost:10003",
            "sync",
            {"ts": 0, "behind": None, "status": "invalid"},
            {"memgraph": {"ts": 0, "behind": 0, "status": "invalid"}},
        ),
    ]

    mg_sleep_and_assert_until_role_change(
        lambda: execute_and_fetch_all(new_main_cursor, "SHOW REPLICATION ROLE;")[0][0], "main"
    )
    mg_sleep_and_assert_collection(expected_data_on_new_main, partial(show_replicas, new_main_cursor))

    interactive_mg_runner.start(inner_instances_description, "instance_3")
    expected_data_on_new_main_old_alive = [
        (
            "instance_2",
            "localhost:10002",
            "sync",
            {"ts": 0, "behind": None, "status": "ready"},
            {"memgraph": {"ts": 0, "behind": 0, "status": "ready"}},
        ),
        (
            "instance_3",
            "localhost:10003",
            "sync",
            {"ts": 0, "behind": None, "status": "ready"},
            {"memgraph": {"ts": 0, "behind": 0, "status": "ready"}},
        ),
    ]

    mg_sleep_and_assert_collection(expected_data_on_new_main_old_alive, partial(show_replicas, new_main_cursor))


def test_distributed_automatic_failover_with_leadership_change(test_name):
    inner_instances_description = get_instances_description_no_setup(test_name=test_name)

    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)

    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    interactive_mg_runner.kill(inner_instances_description, "coordinator_3")
    interactive_mg_runner.kill(inner_instances_description, "instance_3")

    coord_cursor_1 = connect(host="localhost", port=7690).cursor()
    coord_cursor_2 = connect(host="localhost", port=7691).cursor()

    leader_data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "down", "follower"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "down", "replica"),
    ]

    wait_for_status_change(partial(show_instances, coord_cursor_1), {"instance_1", "instance_2"}, "main")

    leader_name = find_instance_and_assert_instances(
        instance_role="leader", num_coordinators=3, coord_ids_to_skip_validation={3}
    )
    main_name = find_instance_and_assert_instances(
        instance_role="main", num_coordinators=3, coord_ids_to_skip_validation={3}
    )

    leader_data = update_tuple_value(leader_data, main_name, 0, -1, "main")
    leader_data = update_tuple_value(leader_data, leader_name, 0, -1, "leader")

    mg_sleep_and_assert(leader_data, partial(show_instances, coord_cursor_1))
    mg_sleep_and_assert(leader_data, partial(show_instances, coord_cursor_2))

    def connect_to_main_instance():
        main_instance_name = main_name
        assert main_instance_name is not None

        port_mapping = {"instance_1": 7687, "instance_2": 7688}

        assert main_instance_name in port_mapping, f"Main is not in mappings, but main is {main_instance_name}"

        main_instance_port = port_mapping.get(main_instance_name)

        if main_instance_port is not None:
            return connect(host="localhost", port=main_instance_port).cursor()

        return None

    new_main_cursor = connect_to_main_instance()
    assert new_main_cursor is not None, "Main cursor is not found!"

    all_possible_states = [
        (
            "instance_1",
            "localhost:10001",
            "sync",
            {"ts": 0, "behind": None, "status": "ready"},
            {"memgraph": {"ts": 0, "behind": 0, "status": "ready"}},
        ),
        (
            "instance_2",
            "localhost:10002",
            "sync",
            {"ts": 0, "behind": None, "status": "ready"},
            {"memgraph": {"ts": 0, "behind": 0, "status": "ready"}},
        ),
        (
            "instance_3",
            "localhost:10003",
            "sync",
            {"ts": 0, "behind": None, "status": "invalid"},
            {"memgraph": {"ts": 0, "behind": 0, "status": "invalid"}},
        ),
    ]

    mg_sleep_and_assert_until_role_change(
        lambda: execute_and_fetch_all(new_main_cursor, "SHOW REPLICATION ROLE;")[0][0], "main"
    )
    expected_data_on_new_main = [state for state in all_possible_states if state[0] != main_name]
    mg_sleep_and_assert_collection(expected_data_on_new_main, partial(show_replicas, new_main_cursor))

    interactive_mg_runner.start(inner_instances_description, "instance_3")

    all_possible_states = [
        (
            "instance_1",
            "localhost:10001",
            "sync",
            {"ts": 0, "behind": None, "status": "ready"},
            {"memgraph": {"ts": 0, "behind": 0, "status": "ready"}},
        ),
        (
            "instance_2",
            "localhost:10002",
            "sync",
            {"ts": 0, "behind": None, "status": "ready"},
            {"memgraph": {"ts": 0, "behind": 0, "status": "ready"}},
        ),
        (
            "instance_3",
            "localhost:10003",
            "sync",
            {"ts": 0, "behind": None, "status": "ready"},
            {"memgraph": {"ts": 0, "behind": 0, "status": "ready"}},
        ),
    ]
    expected_data_on_new_main_old_alive = [state for state in all_possible_states if state[0] != main_name]
    mg_sleep_and_assert_collection(expected_data_on_new_main_old_alive, partial(show_replicas, new_main_cursor))

    interactive_mg_runner.start(inner_instances_description, "coordinator_3")


def test_no_leader_after_leader_and_follower_die(test_name):
    # 1. Register all but one replication instance on the first leader.
    # 2. Kill the leader and a follower.
    # 3. Check that the remaining follower is not promoted to leader by trying to register remaining replication instance.

    inner_memgraph_instances = get_instances_description_no_setup(test_name=test_name)
    interactive_mg_runner.start_all(inner_memgraph_instances, keep_directories=False)

    coord_cursor_3 = connect(host="localhost", port=7692).cursor()

    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    interactive_mg_runner.kill(inner_memgraph_instances, "coordinator_3")
    interactive_mg_runner.kill(inner_memgraph_instances, "coordinator_2")

    coord_cursor_1 = connect(host="localhost", port=7690).cursor()
    # The remaining follower has no leader to forward the read to, so nothing is reported.
    mg_sleep_and_assert([], partial(show_instances, coord_cursor_1))

    with pytest.raises(Exception) as e:
        execute_and_fetch_all(
            coord_cursor_1,
            "REGISTER INSTANCE instance_1 WITH CONFIG {'bolt_server': 'localhost:7687', 'management_server': 'localhost:10011', 'replication_server': 'localhost:10001'};",
        )
        assert "Couldn't register replica instance since coordinator is not a leader!" in str(e)


def test_old_main_comes_back_on_new_leader_as_main(test_name):
    # 1. Start all instances.
    # 2. Kill all instances
    # 3. Kill the leader
    # 4. Start the old main instance
    # 5. Run SHOW INSTANCES on the new leader and check that the old main instance is main once again

    inner_memgraph_instances = get_instances_description_no_setup(test_name=test_name)
    interactive_mg_runner.start_all(inner_memgraph_instances, keep_directories=False)

    coord_cursor_3 = connect(host="localhost", port=7692).cursor()

    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    interactive_mg_runner.kill(inner_memgraph_instances, "instance_1")
    interactive_mg_runner.kill(inner_memgraph_instances, "instance_2")
    interactive_mg_runner.kill(inner_memgraph_instances, "instance_3")
    interactive_mg_runner.kill(inner_memgraph_instances, "coordinator_3")

    coord_cursor_1 = connect(host="localhost", port=7690).cursor()
    coord_cursor_2 = connect(host="localhost", port=7691).cursor()

    interactive_mg_runner.start(inner_memgraph_instances, "instance_3")
    interactive_mg_runner.start(inner_memgraph_instances, "instance_1")
    interactive_mg_runner.start(inner_memgraph_instances, "instance_2")

    coord1_leader_data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "leader"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "down", "follower"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]

    coord2_leader_data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "leader"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "down", "follower"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]

    mg_sleep_and_assert_multiple(
        [coord1_leader_data, coord2_leader_data],
        [partial(show_instances, coord_cursor_1), partial(show_instances, coord_cursor_2)],
    )
    mg_sleep_and_assert_multiple(
        [coord1_leader_data, coord2_leader_data],
        [partial(show_instances, coord_cursor_1), partial(show_instances, coord_cursor_2)],
    )

    new_main_cursor = connect(host="localhost", port=7689).cursor()

    replicas = [
        (
            "instance_1",
            "localhost:10001",
            "sync",
            {"ts": 0, "behind": None, "status": "ready"},
            {"memgraph": {"ts": 0, "behind": 0, "status": "ready"}},
        ),
        (
            "instance_2",
            "localhost:10002",
            "sync",
            {"ts": 0, "behind": None, "status": "ready"},
            {"memgraph": {"ts": 0, "behind": 0, "status": "ready"}},
        ),
    ]
    mg_sleep_and_assert_collection(replicas, partial(show_replicas, new_main_cursor))

    execute_and_fetch_all(new_main_cursor, "CREATE (n:Node {name: 'node'})")

    replica_1_cursor = connect(host="localhost", port=7687).cursor()
    assert len(execute_and_fetch_all(replica_1_cursor, "MATCH (n) RETURN n;")) == 1

    replica_2_cursor = connect(host="localhost", port=7688).cursor()
    assert len(execute_and_fetch_all(replica_2_cursor, "MATCH (n) RETURN n;")) == 1

    interactive_mg_runner.start(inner_memgraph_instances, "coordinator_3")


def test_registering_4_coords(test_name):
    # Goal of this test is to assure registering of multiple coordinators in row works
    INSTANCES_DESCRIPTION = {
        "instance_1": {
            "args": [
                "--bolt-port",
                "7687",
                "--log-level",
                "TRACE",
                "--management-port",
                "10011",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/instance_1.log",
            "data_directory": f"{get_data_path(file, test_name)}/instance_1",
            "setup_queries": [],
        },
        "instance_2": {
            "args": [
                "--bolt-port",
                "7688",
                "--log-level",
                "TRACE",
                "--management-port",
                "10012",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/instance_2.log",
            "data_directory": f"{get_data_path(file, test_name)}/instance_2",
            "setup_queries": [],
        },
        "instance_3": {
            "args": [
                "--bolt-port",
                "7689",
                "--log-level",
                "TRACE",
                "--management-port",
                "10013",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/instance_3.log",
            "data_directory": f"{get_data_path(file, test_name)}/instance_3",
            "setup_queries": [],
        },
        "coordinator_1": {
            "args": [
                "--bolt-port",
                "7690",
                "--log-level=TRACE",
                "--coordinator-id=1",
                "--coordinator-port=10111",
                "--management-port=10121",
                "--coordinator-hostname=localhost",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/coordinator_1.log",
            "data_directory": f"{get_data_path(file, test_name)}/coordinator_1",
            "setup_queries": [],
        },
        "coordinator_2": {
            "args": [
                "--bolt-port",
                "7691",
                "--log-level=TRACE",
                "--coordinator-id=2",
                "--coordinator-port=10112",
                "--management-port=10122",
                "--coordinator-hostname=localhost",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/coordinator_2.log",
            "data_directory": f"{get_data_path(file, test_name)}/coordinator_2",
            "setup_queries": [],
        },
        "coordinator_3": {
            "args": [
                "--bolt-port",
                "7692",
                "--log-level=TRACE",
                "--coordinator-id=3",
                "--coordinator-port=10113",
                "--management-port=10123",
                "--coordinator-hostname=localhost",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/coordinator_3.log",
            "data_directory": f"{get_data_path(file, test_name)}/coordinator_3",
            "setup_queries": [],
        },
        "coordinator_4": {
            "args": [
                "--bolt-port",
                "7693",
                "--log-level=TRACE",
                "--coordinator-id=4",
                "--coordinator-port=10114",
                "--management-port=10124",
                "--coordinator-hostname=localhost",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/coordinator_4.log",
            "data_directory": f"{get_data_path(file, test_name)}/coordinator_4",
            "setup_queries": [
                "ADD COORDINATOR 1 WITH CONFIG {'bolt_server': 'localhost:7690', 'coordinator_server': 'localhost:10111', 'management_server': 'localhost:10121'}",
                "ADD COORDINATOR 2 WITH CONFIG {'bolt_server': 'localhost:7691', 'coordinator_server': 'localhost:10112', 'management_server': 'localhost:10122'}",
                "ADD COORDINATOR 3 WITH CONFIG {'bolt_server': 'localhost:7692', 'coordinator_server': 'localhost:10113', 'management_server': 'localhost:10123'}",
                "ADD COORDINATOR 4 WITH CONFIG {'bolt_server': 'localhost:7693', 'coordinator_server': 'localhost:10114', 'management_server': 'localhost:10124'}",
                "REGISTER INSTANCE instance_1 WITH CONFIG {'bolt_server': 'localhost:7687', 'management_server': 'localhost:10011', 'replication_server': 'localhost:10001'};",
                "REGISTER INSTANCE instance_2 WITH CONFIG {'bolt_server': 'localhost:7688', 'management_server': 'localhost:10012', 'replication_server': 'localhost:10002'};",
                "REGISTER INSTANCE instance_3 WITH CONFIG {'bolt_server': 'localhost:7689', 'management_server': 'localhost:10013', 'replication_server': 'localhost:10003'};",
                "SET INSTANCE instance_3 TO MAIN",
            ],
        },
    }

    interactive_mg_runner.start_all(INSTANCES_DESCRIPTION, keep_directories=False)

    coord_cursor = connect(host="localhost", port=7693).cursor()

    expected_data_on_coord = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "follower"),
        ("coordinator_4", "localhost:7693", "localhost:10114", "localhost:10124", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]
    mg_sleep_and_assert(expected_data_on_coord, partial(show_instances, coord_cursor))


def test_registering_coord_log_store(test_name):
    # Goal of this test is to assure registering a bunch of instances and de-registering works properly
    # w.r.t nuRaft log
    # 1. Start basic instances # 3 logs
    # 2. Check all is there
    # 3. Create 3 additional instances and add them to cluster # 3 logs -> 1st snapshot
    # 4. Check everything is there
    # 5. Set main # 1 log
    # 6. Check correct state
    # 7. Drop 2 new instances # 2 logs
    # 8. Check correct state
    # 9. Drop 1 new instance # 1 log -> 2nd snapshot
    # 10. Check correct state

    INSTANCES_DESCRIPTION = {
        "instance_1": {
            "args": [
                "--bolt-port",
                "7687",
                "--log-level",
                "TRACE",
                "--management-port",
                "10011",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/instance_1.log",
            "data_directory": f"{get_data_path(file, test_name)}/instance_1",
            "setup_queries": [],
        },
        "instance_2": {
            "args": [
                "--bolt-port",
                "7688",
                "--log-level",
                "TRACE",
                "--management-port",
                "10012",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/instance_2.log",
            "data_directory": f"{get_data_path(file, test_name)}/instance_2",
            "setup_queries": [],
        },
        "instance_3": {
            "args": [
                "--bolt-port",
                "7689",
                "--log-level",
                "TRACE",
                "--management-port",
                "10013",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/instance_3.log",
            "data_directory": f"{get_data_path(file, test_name)}/instance_3",
            "setup_queries": [],
        },
        "coordinator_1": {
            "args": [
                "--bolt-port",
                "7690",
                "--log-level=TRACE",
                "--coordinator-id=1",
                "--coordinator-port=10111",
                "--coordinator-hostname",
                "localhost",
                "--management-port=10121",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/coordinator_1.log",
            "data_directory": f"{get_data_path(file, test_name)}/coordinator_1",
            "setup_queries": [],
        },
        "coordinator_2": {
            "args": [
                "--bolt-port",
                "7691",
                "--log-level=TRACE",
                "--coordinator-id=2",
                "--coordinator-port=10112",
                "--coordinator-hostname",
                "localhost",
                "--management-port=10122",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/coordinator_2.log",
            "data_directory": f"{get_data_path(file, test_name)}/coordinator_2",
            "setup_queries": [],
        },
        "coordinator_3": {
            "args": [
                "--bolt-port",
                "7692",
                "--log-level=TRACE",
                "--coordinator-id=3",
                "--coordinator-port=10113",
                "--coordinator-hostname",
                "localhost",
                "--management-port=10123",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/coordinator_3.log",
            "data_directory": f"{get_data_path(file, test_name)}/coordinator_3",
            "setup_queries": [],
        },
        "coordinator_4": {
            "args": [
                "--bolt-port",
                "7693",
                "--log-level=TRACE",
                "--coordinator-id=4",
                "--coordinator-port=10114",
                "--coordinator-hostname",
                "localhost",
                "--management-port=10124",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/coordinator_4.log",
            "data_directory": f"{get_data_path(file, test_name)}/coordinator_4",
            "setup_queries": [
                "ADD COORDINATOR 1 WITH CONFIG {'bolt_server': 'localhost:7690', 'coordinator_server': 'localhost:10111', 'management_server': 'localhost:10121'}",
                "ADD COORDINATOR 2 WITH CONFIG {'bolt_server': 'localhost:7691', 'coordinator_server': 'localhost:10112', 'management_server': 'localhost:10122'}",
                "ADD COORDINATOR 3 WITH CONFIG {'bolt_server': 'localhost:7692', 'coordinator_server': 'localhost:10113',  'management_server': 'localhost:10123'}",
                "ADD COORDINATOR 4 WITH CONFIG {'bolt_server': 'localhost:7693', 'coordinator_server': 'localhost:10114', 'management_server': 'localhost:10124'}",
                "REGISTER INSTANCE instance_1 WITH CONFIG {'bolt_server': 'localhost:7687', 'management_server': 'localhost:10011', 'replication_server': 'localhost:10001'};",
                "REGISTER INSTANCE instance_2 WITH CONFIG {'bolt_server': 'localhost:7688', 'management_server': 'localhost:10012', 'replication_server': 'localhost:10002'};",
                "REGISTER INSTANCE instance_3 WITH CONFIG {'bolt_server': 'localhost:7689', 'management_server': 'localhost:10013', 'replication_server': 'localhost:10003'};",
            ],
        },
    }
    assert "SET INSTANCE instance_3 TO MAIN" not in INSTANCES_DESCRIPTION["coordinator_4"]["setup_queries"]

    # 1
    interactive_mg_runner.start_all(INSTANCES_DESCRIPTION, keep_directories=False)

    # 2
    coord_cursor = connect(host="localhost", port=7693).cursor()

    coordinators = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "follower"),
        ("coordinator_4", "localhost:7693", "localhost:10114", "localhost:10124", "up", "leader"),
    ]

    basic_instances = [
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "replica"),
    ]

    expected_data_on_coord = []
    expected_data_on_coord.extend(coordinators)
    expected_data_on_coord.extend(basic_instances)

    mg_sleep_and_assert(expected_data_on_coord, partial(show_instances, coord_cursor))

    # 3
    instances_ports_added = [10011, 10012, 10013]
    bolt_port_id = 7700
    manag_port_id = 10014

    additional_instances = []
    for i in range(4, 7):
        instance_name = f"instance_{i}"
        args_desc = [
            "--log-level=TRACE",
        ]

        bolt_port = f"--bolt-port={bolt_port_id}"

        manag_server_port = f"--management-port={manag_port_id}"

        args_desc.append(bolt_port)
        args_desc.append(manag_server_port)

        instance_description = {
            "args": args_desc,
            "log_file": f"{get_logs_path(file, test_name)}/instance_{i}.log",
            "data_directory": f"{get_data_path(file, test_name)}/instance_{i}",
            "setup_queries": [],
        }

        full_instance_desc = {instance_name: instance_description}
        interactive_mg_runner.start(full_instance_desc, instance_name)
        repl_port_id = manag_port_id - 10
        assert repl_port_id < 10011, "Wrong test setup, repl port must be smaller than smallest coord port id"

        bolt_server = f"localhost:{bolt_port_id}"
        management_server = f"localhost:{manag_port_id}"
        repl_server = f"localhost:{repl_port_id}"

        config_str = f"{{'bolt_server': '{bolt_server}', 'management_server': '{management_server}', 'replication_server': '{repl_server}'}}"

        execute_and_fetch_all(
            coord_cursor,
            f"REGISTER INSTANCE {instance_name} WITH CONFIG {config_str}",
        )

        additional_instances.append((f"{instance_name}", bolt_server, "", management_server, "up", "replica"))
        instances_ports_added.append(manag_port_id)
        manag_port_id += 1
        bolt_port_id += 1

    # 4
    expected_data_on_coord.extend(additional_instances)

    mg_sleep_and_assert(expected_data_on_coord, partial(show_instances, coord_cursor))

    # 5
    execute_and_fetch_all(coord_cursor, "SET INSTANCE instance_3 TO MAIN")

    # 6
    basic_instances.pop()
    basic_instances.append(("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"))

    new_expected_data_on_coordinator = []

    new_expected_data_on_coordinator.extend(coordinators)
    new_expected_data_on_coordinator.extend(basic_instances)
    new_expected_data_on_coordinator.extend(additional_instances)

    mg_sleep_and_assert(new_expected_data_on_coordinator, partial(show_instances, coord_cursor))

    # 7
    for i in range(6, 4, -1):
        execute_and_fetch_all(coord_cursor, f"UNREGISTER INSTANCE instance_{i};")
        additional_instances.pop()

    new_expected_data_on_coordinator = []
    new_expected_data_on_coordinator.extend(coordinators)
    new_expected_data_on_coordinator.extend(basic_instances)
    new_expected_data_on_coordinator.extend(additional_instances)

    # 8
    mg_sleep_and_assert(new_expected_data_on_coordinator, partial(show_instances, coord_cursor))

    # 9

    new_expected_data_on_coordinator = []
    new_expected_data_on_coordinator.extend(coordinators)
    new_expected_data_on_coordinator.extend(basic_instances)

    execute_and_fetch_all(coord_cursor, f"UNREGISTER INSTANCE instance_4;")

    # 10
    mg_sleep_and_assert(new_expected_data_on_coordinator, partial(show_instances, coord_cursor))


def test_multiple_failovers_in_row_no_leadership_change(test_name):
    # Goal of this test is to assure multiple failovers in row work without leadership change
    # 1. Start basic instances
    # 2. Check all is there
    # 3. Kill MAIN (instance_3)
    # 4. Expect failover (instance_1)
    # 5. Kill instance_1
    # 6. Expect failover instance_2
    # 7. Start instance_3
    # 8. Expect instance_3 and instance_2 (MAIN) up
    # 9. Kill instance_2
    # 10. Expect instance_3 MAIN
    # 11. Write some data on instance_3
    # 12. Start instance_2 and instance_1
    # 13. Expect instance_1 and instance2 to be up and cluster to have correct state
    # 13. Expect data to be replicated

    # 1
    inner_memgraph_instances = get_instances_description_no_setup(test_name=test_name)
    interactive_mg_runner.start_all(inner_memgraph_instances, keep_directories=False)

    coord_cursor_3 = connect(host="localhost", port=7692).cursor()

    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    # 2

    data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]

    coord_cursor_1 = connect(host="localhost", port=7690).cursor()
    coord_cursor_2 = connect(host="localhost", port=7691).cursor()

    mg_sleep_and_assert_collection(data, partial(show_instances, coord_cursor_1))
    mg_sleep_and_assert_collection(data, partial(show_instances, coord_cursor_2))
    mg_sleep_and_assert_collection(data, partial(show_instances, coord_cursor_3))

    # 3

    interactive_mg_runner.kill(inner_memgraph_instances, "instance_3")

    # 4

    data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "main"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "down", "replica"),
    ]

    mg_sleep_and_assert_collection(data, partial(show_instances, coord_cursor_1))
    mg_sleep_and_assert_collection(data, partial(show_instances, coord_cursor_2))
    mg_sleep_and_assert_collection(data, partial(show_instances, coord_cursor_3))

    # 5
    interactive_mg_runner.kill(inner_memgraph_instances, "instance_1")

    # 6
    data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "down", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "main"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "down", "replica"),
    ]

    mg_sleep_and_assert_collection(data, partial(show_instances, coord_cursor_1))
    mg_sleep_and_assert_collection(data, partial(show_instances, coord_cursor_2))
    mg_sleep_and_assert_collection(data, partial(show_instances, coord_cursor_3))

    # 7

    interactive_mg_runner.start(inner_memgraph_instances, "instance_3")

    # 8

    data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "down", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "main"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "replica"),
    ]

    mg_sleep_and_assert_collection(data, partial(show_instances, coord_cursor_1))
    mg_sleep_and_assert_collection(data, partial(show_instances, coord_cursor_2))
    mg_sleep_and_assert_collection(data, partial(show_instances, coord_cursor_3))

    # 9
    interactive_mg_runner.kill(inner_memgraph_instances, "instance_2")

    # 10
    data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "down", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "down", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]

    mg_sleep_and_assert_collection(data, partial(show_instances, coord_cursor_1))
    mg_sleep_and_assert_collection(data, partial(show_instances, coord_cursor_2))
    mg_sleep_and_assert_collection(data, partial(show_instances, coord_cursor_3))

    # 11

    instance_3_cursor = connect(port=7689, host="localhost").cursor()

    mg_sleep_and_assert_until_role_change(
        lambda: execute_and_fetch_all(instance_3_cursor, "SHOW REPLICATION ROLE;")[0][0], "main"
    )

    wait_until_main_writeable(instance_3_cursor, "CREATE ();")

    # 12
    interactive_mg_runner.start(inner_memgraph_instances, "instance_1")
    interactive_mg_runner.start(inner_memgraph_instances, "instance_2")

    # 13
    data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]

    mg_sleep_and_assert_collection(data, partial(show_instances, coord_cursor_1))
    mg_sleep_and_assert_collection(data, partial(show_instances, coord_cursor_2))
    mg_sleep_and_assert_collection(data, partial(show_instances, coord_cursor_3))

    # 14.

    replicas = [
        (
            "instance_1",
            "localhost:10001",
            "sync",
            {"ts": 0, "behind": None, "status": "ready"},
            {"memgraph": {"ts": 3, "behind": 0, "status": "ready"}},
        ),
        (
            "instance_2",
            "localhost:10002",
            "sync",
            {"ts": 0, "behind": None, "status": "ready"},
            {"memgraph": {"ts": 3, "behind": 0, "status": "ready"}},
        ),
    ]
    mg_sleep_and_assert_collection(replicas, partial(show_replicas, instance_3_cursor))

    instance1_cursor = connect(port=7687, host="localhost").cursor()
    instance2_cursor = connect(port=7688, host="localhost").cursor()
    mg_sleep_and_assert(1, partial(get_vertex_count, instance1_cursor))
    mg_sleep_and_assert(1, partial(get_vertex_count, instance2_cursor))


def test_multiple_old_mains_single_failover(test_name):
    # Goal of this test is to check when leadership changes
    # and we have old MAIN down, that we don't start failover
    # 1. Start all instances.
    # 2. Kill the main instance
    # 3. Do failover
    # 4. Kill other main
    # 5. Kill leader
    # 6. Leave first main down, and start second main
    # 7. Second main should write data to new instance all the time

    # 1
    inner_instances_description = get_instances_description_no_setup(test_name=test_name)

    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)

    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    coordinators = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
    ]

    basic_instances = [
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]

    expected_data_on_coord = []
    expected_data_on_coord.extend(coordinators)
    expected_data_on_coord.extend(basic_instances)

    mg_sleep_and_assert(expected_data_on_coord, partial(show_instances, coord_cursor_3))

    # 2

    interactive_mg_runner.kill(inner_instances_description, "instance_3")

    # 3

    basic_instances = [
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "main"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "down", "replica"),
    ]

    expected_data_on_coord = []
    expected_data_on_coord.extend(coordinators)
    expected_data_on_coord.extend(basic_instances)

    mg_sleep_and_assert(expected_data_on_coord, partial(show_instances, coord_cursor_3))

    # 4

    interactive_mg_runner.kill(inner_instances_description, "instance_1")

    # 5
    interactive_mg_runner.kill(inner_instances_description, "coordinator_3")

    # 6

    interactive_mg_runner.start(inner_instances_description, "instance_1")

    # 7

    coord_cursor_1 = connect(host="localhost", port=7690).cursor()
    coord_cursor_2 = connect(host="localhost", port=7691).cursor()

    coord1_leader_data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "leader"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "down", "follower"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "main"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "down", "replica"),
    ]

    coord2_leader_data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "leader"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "down", "follower"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "main"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "down", "replica"),
    ]

    mg_sleep_and_assert_multiple(
        [coord1_leader_data, coord2_leader_data],
        [partial(show_instances, coord_cursor_1), partial(show_instances, coord_cursor_2)],
    )
    mg_sleep_and_assert_multiple(
        [coord1_leader_data, coord2_leader_data],
        [partial(show_instances, coord_cursor_1), partial(show_instances, coord_cursor_2)],
    )

    instance_1_cursor = connect(host="localhost", port=7687).cursor()

    replicas = [
        (
            "instance_2",
            "localhost:10002",
            "sync",
            {"behind": None, "status": "ready", "ts": 0},
            {"memgraph": {"behind": 0, "status": "ready", "ts": 0}},
        ),
        (
            "instance_3",
            "localhost:10003",
            "sync",
            {"behind": None, "status": "invalid", "ts": 0},
            {"memgraph": {"behind": 0, "status": "invalid", "ts": 0}},
        ),
    ]
    mg_sleep_and_assert_collection(replicas, partial(show_replicas, instance_1_cursor))

    vertex_count = 0
    instance_1_cursor = connect(port=7687, host="localhost").cursor()
    instance_2_cursor = connect(port=7688, host="localhost").cursor()

    mg_sleep_and_assert(vertex_count, partial(get_vertex_count, instance_1_cursor))
    mg_sleep_and_assert(vertex_count, partial(get_vertex_count, instance_2_cursor))

    time_slept = 0
    failover_time = 5
    while time_slept < failover_time:
        execute_and_fetch_all(instance_1_cursor, "CREATE ();")
        vertex_count += 1

        assert vertex_count == execute_and_fetch_all(instance_1_cursor, "MATCH (n) RETURN count(n);")[0][0]
        assert vertex_count == execute_and_fetch_all(instance_2_cursor, "MATCH (n) RETURN count(n);")[0][0]
        time.sleep(0.1)
        time_slept += 0.1


def test_coordinator_gets_info_on_other_coordinators(test_name):
    # Goal of this test is to check that coordinator which has cluster state
    # after restart gets info on other cluster also which is added in meantime
    # 1. Start all instances.
    # 2. Check everything works correctly
    # 3. Kill one coordinator
    # 4. Wait until it is down
    # 5. Register new coordinator
    # 6. Check that leaders and followers see each other
    # 7. Start coordinator which is down
    # 8. Check that such coordinator has correct info

    # 1

    inner_instances_description = get_instances_description_no_setup(test_name=test_name)

    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)

    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    # 2

    coord_cursor_1 = connect(host="localhost", port=7690).cursor()
    coord_cursor_2 = connect(host="localhost", port=7691).cursor()

    data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]

    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_3))
    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_1))
    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_2))

    instance_3_cursor = connect(host="localhost", port=7689).cursor()

    replicas = [
        (
            "instance_1",
            "localhost:10001",
            "sync",
            {"behind": None, "status": "ready", "ts": 0},
            {"memgraph": {"behind": 0, "status": "ready", "ts": 0}},
        ),
        (
            "instance_2",
            "localhost:10002",
            "sync",
            {"behind": None, "status": "ready", "ts": 0},
            {"memgraph": {"behind": 0, "status": "ready", "ts": 0}},
        ),
    ]
    mg_sleep_and_assert_collection(replicas, partial(show_replicas, instance_3_cursor))

    vertex_count = 0
    instance_1_cursor = connect(port=7687, host="localhost").cursor()
    instance_2_cursor = connect(port=7688, host="localhost").cursor()

    mg_sleep_and_assert(vertex_count, partial(get_vertex_count, instance_1_cursor))
    mg_sleep_and_assert(vertex_count, partial(get_vertex_count, instance_2_cursor))

    # 3

    interactive_mg_runner.kill(inner_instances_description, "coordinator_2")

    # 4

    while True:
        try:
            execute_and_fetch_all(coord_cursor_2, "SHOW INSTANCES;")
            time.sleep(0.1)
        except Exception:
            break

    # 5

    other_instances = {
        "coordinator_4": {
            "args": [
                "--bolt-port",
                "7693",
                "--log-level=TRACE",
                "--coordinator-id=4",
                "--coordinator-port=10114",
                "--management-port=10124",
                "--coordinator-hostname",
                "localhost",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/coordinator_4.log",
            "data_directory": f"{get_data_path(file, test_name)}/coordinator_4",
            "setup_queries": [],
        },
    }

    interactive_mg_runner.start(other_instances, "coordinator_4")
    execute_and_fetch_all(
        coord_cursor_3,
        "ADD COORDINATOR 4 WITH CONFIG {'bolt_server': 'localhost:7693', 'coordinator_server': 'localhost:10114', 'management_server': 'localhost:10124'};",
    )

    # 6

    coord_cursor_4 = connect(host="localhost", port=7693).cursor()

    coord2_down_data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "down", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("coordinator_4", "localhost:7693", "localhost:10114", "localhost:10124", "up", "follower"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]
    mg_sleep_and_assert(coord2_down_data, partial(show_instances, coord_cursor_3))
    mg_sleep_and_assert(coord2_down_data, partial(show_instances, coord_cursor_1))
    mg_sleep_and_assert(coord2_down_data, partial(show_instances, coord_cursor_4))

    # 7

    interactive_mg_runner.start(inner_instances_description, "coordinator_2")

    # 8

    coord2_up_data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("coordinator_4", "localhost:7693", "localhost:10114", "localhost:10124", "up", "follower"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]

    coord_cursor_2 = connect(host="localhost", port=7691).cursor()
    mg_sleep_and_assert(coord2_up_data, partial(show_instances, coord_cursor_2))


def test_registration_works_after_main_set(test_name):
    # This test tries to register first main and set it to main and afterwards register other instances
    # 1. Start all instances.
    # 2. Check everything works correctly

    # 1
    inner_instances_description = get_instances_description_no_setup(test_name=test_name)

    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)

    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    # 2
    coord_cursor_1 = connect(host="localhost", port=7690).cursor()
    coord_cursor_2 = connect(host="localhost", port=7691).cursor()

    data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]

    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_3))
    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_1))
    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_2))

    instance_3_cursor = connect(host="localhost", port=7689).cursor()

    replicas = [
        (
            "instance_1",
            "localhost:10001",
            "sync",
            {"behind": None, "status": "ready", "ts": 0},
            {"memgraph": {"behind": 0, "status": "ready", "ts": 0}},
        ),
        (
            "instance_2",
            "localhost:10002",
            "sync",
            {"behind": None, "status": "ready", "ts": 0},
            {"memgraph": {"behind": 0, "status": "ready", "ts": 0}},
        ),
    ]
    mg_sleep_and_assert_collection(replicas, partial(show_replicas, instance_3_cursor))

    vertex_count = 0
    instance_1_cursor = connect(port=7687, host="localhost").cursor()
    instance_2_cursor = connect(port=7688, host="localhost").cursor()

    mg_sleep_and_assert(vertex_count, partial(get_vertex_count, instance_1_cursor))
    mg_sleep_and_assert(vertex_count, partial(get_vertex_count, instance_2_cursor))


def test_coordinator_user_action_demote_instance_to_replica(test_name):
    # Goal of this test is to check that it is not possible to register instance on follower coord
    # 1. Start all instances.
    # 2. Check everything works correctly
    # 3. Try to demote instance to replica
    # 4. Check we have correct state

    # 1
    inner_instances_description = get_instances_description_no_setup(test_name=test_name)

    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)

    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    # 2
    coord_cursor_1 = connect(host="localhost", port=7690).cursor()
    coord_cursor_2 = connect(host="localhost", port=7691).cursor()

    data_original = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]

    mg_sleep_and_assert(data_original, partial(show_instances, coord_cursor_3))
    mg_sleep_and_assert(data_original, partial(show_instances, coord_cursor_1))
    mg_sleep_and_assert(data_original, partial(show_instances, coord_cursor_2))

    instance_3_cursor = connect(host="localhost", port=7689).cursor()

    replicas = [
        (
            "instance_1",
            "localhost:10001",
            "sync",
            {"behind": None, "status": "ready", "ts": 0},
            {"memgraph": {"behind": 0, "status": "ready", "ts": 0}},
        ),
        (
            "instance_2",
            "localhost:10002",
            "sync",
            {"behind": None, "status": "ready", "ts": 0},
            {"memgraph": {"behind": 0, "status": "ready", "ts": 0}},
        ),
    ]
    mg_sleep_and_assert_collection(replicas, partial(show_replicas, instance_3_cursor))

    vertex_count = 0
    instance_1_cursor = connect(port=7687, host="localhost").cursor()
    instance_2_cursor = connect(port=7688, host="localhost").cursor()

    mg_sleep_and_assert(vertex_count, partial(get_vertex_count, instance_1_cursor))
    mg_sleep_and_assert(vertex_count, partial(get_vertex_count, instance_2_cursor))

    # 3

    execute_and_fetch_all(
        coord_cursor_3,
        "DEMOTE INSTANCE instance_3",
    )

    # 4.

    data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "replica"),
    ]

    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_3))
    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_1))
    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_2))

    mg_sleep_and_assert_until_role_change(
        lambda: execute_and_fetch_all(instance_3_cursor, "SHOW REPLICATION ROLE;")[0][0], "replica"
    )

    with pytest.raises(Exception) as e:
        execute_and_fetch_all(instance_3_cursor, "SHOW REPLICAS;")
    assert str(e.value) == "Show replicas query should only be run on the main instance."

    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_3))
    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_1))
    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_2))

    execute_and_fetch_all(coord_cursor_3, "SET INSTANCE instance_3 TO MAIN;")

    mg_sleep_and_assert(data_original, partial(show_instances, coord_cursor_3))
    mg_sleep_and_assert(data_original, partial(show_instances, coord_cursor_1))
    mg_sleep_and_assert(data_original, partial(show_instances, coord_cursor_2))


def test_coordinator_user_action_force_reset_works(test_name):
    # Goal of this test is to check that it is not possible to register instance on follower coord
    # 1. Start all instances.
    # 2. Check everything works correctly
    # 3. Try force reset
    # 4. Check we have correct state

    # 1
    inner_instances_description = get_instances_description_no_setup(test_name=test_name)

    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)

    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    # 2
    coord_cursor_1 = connect(host="localhost", port=7690).cursor()
    coord_cursor_2 = connect(host="localhost", port=7691).cursor()

    data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]

    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_3))
    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_1))
    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_2))

    instance_3_cursor = connect(host="localhost", port=7689).cursor()

    replicas = [
        (
            "instance_1",
            "localhost:10001",
            "sync",
            {"behind": None, "status": "ready", "ts": 0},
            {"memgraph": {"behind": 0, "status": "ready", "ts": 0}},
        ),
        (
            "instance_2",
            "localhost:10002",
            "sync",
            {"behind": None, "status": "ready", "ts": 0},
            {"memgraph": {"behind": 0, "status": "ready", "ts": 0}},
        ),
    ]
    mg_sleep_and_assert_collection(replicas, partial(show_replicas, instance_3_cursor))

    vertex_count = 0
    instance_1_cursor = connect(port=7687, host="localhost").cursor()
    instance_2_cursor = connect(port=7688, host="localhost").cursor()

    mg_sleep_and_assert(vertex_count, partial(get_vertex_count, instance_1_cursor))
    mg_sleep_and_assert(vertex_count, partial(get_vertex_count, instance_2_cursor))

    # 3

    execute_and_fetch_all(
        coord_cursor_3,
        "FORCE RESET CLUSTER STATE;",
    )

    # 4.

    data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]

    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_3))
    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_1))
    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_2))


def test_all_coords_down_resume(test_name):
    # Goal of this test is to check that coordinators are able to resume, if cluster is able to resume where it
    # left off if all coordinators go down

    # 1. Start cluster
    # 2. Check everything works correctly
    # 3. Stop all coordinators
    # 4. Start 2 coordinators, one should be leader, and one follower
    # 5. Check everything works correctly

    # 1
    inner_instances_description = get_instances_description_no_setup(test_name=test_name)

    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)

    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    # 2
    coord_cursor_1 = connect(host="localhost", port=7690).cursor()
    coord_cursor_2 = connect(host="localhost", port=7691).cursor()

    data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]

    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_3))
    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_1))
    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_2))

    # 3

    interactive_mg_runner.kill(inner_instances_description, "coordinator_1")
    interactive_mg_runner.kill(inner_instances_description, "coordinator_2")
    interactive_mg_runner.kill(inner_instances_description, "coordinator_3")

    # 4

    with concurrent.futures.ThreadPoolExecutor(2) as executor:
        futures = [
            executor.submit(interactive_mg_runner.start, inner_instances_description, "coordinator_2"),
            executor.submit(interactive_mg_runner.start, inner_instances_description, "coordinator_1"),
        ]
        # Block until both coordinators have fully started and surface any startup errors,
        # otherwise the connect below can race a coordinator whose Bolt server isn't up yet.
        for future in concurrent.futures.as_completed(futures):
            future.result()

    # 5

    leader_data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "down", "follower"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "replica"),
    ]

    coord_cursor_1 = connect(host="localhost", port=7690).cursor()
    wait_for_status_change(partial(show_instances, coord_cursor_1), {"coordinator_1", "coordinator_2"}, "leader")

    leader = find_instance_and_assert_instances(
        instance_role="leader", num_coordinators=3, coord_ids_to_skip_validation={3}
    )

    main = find_instance_and_assert_instances(
        instance_role="main", num_coordinators=3, coord_ids_to_skip_validation={3}
    )
    leader_data = update_tuple_value(leader_data, leader, 0, -1, "leader")
    leader_data = update_tuple_value(leader_data, main, 0, -1, "main")

    coord_cursor_2 = connect(host="localhost", port=7691).cursor()

    mg_sleep_and_assert(leader_data, partial(show_instances, coord_cursor_1))
    mg_sleep_and_assert(leader_data, partial(show_instances, coord_cursor_2))

    # 6
    interactive_mg_runner.kill(inner_instances_description, "instance_3")
    interactive_mg_runner.start(inner_instances_description, "coordinator_3")

    # 7

    leader_data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "follower"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "down", "replica"),
    ]

    wait_for_status_change(partial(show_instances, coord_cursor_1), {"instance_3"}, "replica")

    leader = find_instance_and_assert_instances(instance_role="leader", num_coordinators=3)

    main = find_instance_and_assert_instances(instance_role="main", num_coordinators=3)

    leader_data = update_tuple_value(leader_data, leader, 0, -1, "leader")
    leader_data = update_tuple_value(leader_data, main, 0, -1, "main")

    coord_cursor_3 = connect(host="localhost", port=7692).cursor()

    mg_sleep_and_assert(leader_data, partial(show_instances, coord_cursor_1))
    mg_sleep_and_assert(leader_data, partial(show_instances, coord_cursor_2))
    mg_sleep_and_assert(leader_data, partial(show_instances, coord_cursor_3))


def test_one_coord_down_with_durability_resume(test_name):
    # Goal of this test is to check that coordinators are able to resume, if cluster is able to resume where it
    # left off if all coordinators go down

    # 1. Start cluster
    # 2. Check everything works correctly
    # 3. Stop all coordinators
    # 4. Start 2 coordinators, one should be leader, and one follower
    # 5. Check everything works correctly

    # 1
    inner_instances_description = get_instances_description_no_setup(test_name=test_name)

    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)

    coord_cursor_3 = connect(host="localhost", port=7692).cursor()

    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    # 2
    coord_cursor_1 = connect(host="localhost", port=7690).cursor()
    coord_cursor_2 = connect(host="localhost", port=7691).cursor()

    data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]

    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_3))
    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_1))
    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_2))

    # 3

    interactive_mg_runner.kill(inner_instances_description, "coordinator_1")

    leader_data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "down", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]
    mg_sleep_and_assert(leader_data, partial(show_instances, coord_cursor_3))

    # 4
    interactive_mg_runner.start(inner_instances_description, "coordinator_1")

    # 5

    data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]

    coord_cursor_1 = connect(host="localhost", port=7690).cursor()

    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_3))
    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_1))
    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_2))

    # 6
    interactive_mg_runner.kill(inner_instances_description, "instance_3")

    # 7

    leader_data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "main"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "down", "replica"),
    ]

    mg_sleep_and_assert(leader_data, partial(show_instances, coord_cursor_3))
    mg_sleep_and_assert(leader_data, partial(show_instances, coord_cursor_1))
    mg_sleep_and_assert(leader_data, partial(show_instances, coord_cursor_2))


def test_follower_have_correct_health(test_name):
    # Goal of this test is to check that coordinators are able to resume, if cluster is able to resume where it
    # left off if all coordinators go down

    # 1. Start cluster
    # 2. Check everything works correctly
    # 3. Stop all coordinators
    # 4. Start 2 coordinators, one should be leader, and one follower
    # 5. Check everything works correctly

    # 1
    inner_instances_description = get_instances_description_no_setup(test_name=test_name)

    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)

    setup_queries = get_default_setup_queries()

    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    for query in setup_queries:
        execute_and_fetch_all(coord_cursor_3, query)

    # 2
    coord_cursor_1 = connect(host="localhost", port=7690).cursor()
    coord_cursor_2 = connect(host="localhost", port=7691).cursor()

    data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]

    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_3))
    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_1))
    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_2))


def test_first_coord_restarts(test_name):
    # Goal of this test is to check that first coordinator can restart without any issues

    # 1
    inner_instances_description = get_instances_description_no_setup(test_name=test_name)

    interactive_mg_runner.start(inner_instances_description, "coordinator_1")
    coord_cursor_1 = connect(host="localhost", port=7690).cursor()

    # Empty because 'ADD COORDINATOR 1' wasn't run
    leader_data = [("coordinator_1", "", "localhost:10111", "localhost:10121", "up", "leader")]
    mg_sleep_and_assert(leader_data, partial(show_instances, coord_cursor_1))

    interactive_mg_runner.kill_all(keep_directories=True)

    interactive_mg_runner.start(inner_instances_description, "coordinator_1")

    coord_cursor_1 = connect(host="localhost", port=7690).cursor()
    mg_sleep_and_assert(leader_data, partial(show_instances, coord_cursor_1))


def test_main_reselected_to_become_main(test_name):
    # 1. Start all instances.
    # 2. Kill replica instances
    # 3. Write to main
    # 4. Inject new main UUID
    # 5. Restart all data instances

    inner_instances_description = get_instances_description_no_setup(test_name=test_name)

    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)

    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    # check cluster state
    leader_data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]

    mg_sleep_and_assert(leader_data, partial(show_instances, coord_cursor_3))

    # kill replica instances
    interactive_mg_runner.kill(inner_instances_description, "instance_1")
    interactive_mg_runner.kill(inner_instances_description, "instance_2")

    # Both replicas are reported as down while keeping the replica role from the Raft log.
    leader_data = update_tuple_value(leader_data, "instance_1", 0, -2, "down")
    leader_data = update_tuple_value(leader_data, "instance_2", 0, -2, "down")
    mg_sleep_and_assert(leader_data, partial(show_instances, coord_cursor_3))

    # write to main; the down SYNC replicas are reported through a notification, not an error
    main_cursor = connect(host="localhost", port=7689).cursor()
    execute_and_fetch_all(main_cursor, "CREATE (n:Node {name: 'node'})")

    # check it was written
    def check_data():
        return sorted(list(execute_and_fetch_all(main_cursor, "MATCH(n) RETURN count(*);")))

    mg_sleep_and_assert_collection([(1,)], check_data)

    # inject promote to main with a random uuid
    script_path = os.path.realpath(__file__)
    result = subprocess.run(
        [
            f"{os.path.dirname(script_path)}/memgraph__e2e__high_availability_rpc_comm",
            "127.0.0.1",
            str(interactive_mg_runner.effective_port(10013)),
            "c260a0a9-1aed-415d-aa1e-73f9e64faa33",
        ],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0

    # Bring back all data instances
    interactive_mg_runner.start(inner_instances_description, "instance_2")
    interactive_mg_runner.start(inner_instances_description, "instance_1")
    main_cursor = connect(host="localhost", port=7689).cursor()

    # Wait for state check loop <- should see that main has the wrong UUID and re-promote it
    time.sleep(5)
    leader_data = update_tuple_value(leader_data, "instance_1", 0, -2, "up")
    leader_data = update_tuple_value(leader_data, "instance_1", 0, -1, "replica")
    leader_data = update_tuple_value(leader_data, "instance_2", 0, -2, "up")
    leader_data = update_tuple_value(leader_data, "instance_2", 0, -1, "replica")
    leader_data = update_tuple_value(leader_data, "instance_3", 0, -2, "up")
    leader_data = update_tuple_value(leader_data, "instance_3", 0, -1, "main")
    mg_sleep_and_assert(leader_data, partial(show_instances, coord_cursor_3))

    # check that i1/2 are recovered
    replicas = [
        (
            "instance_1",
            "localhost:10001",
            "sync",
            {"behind": None, "status": "ready", "ts": 0},
            {"memgraph": {"behind": 0, "status": "ready", "ts": 3}},
        ),
        (
            "instance_2",
            "localhost:10002",
            "sync",
            {"behind": None, "status": "ready", "ts": 0},
            {"memgraph": {"behind": 0, "status": "ready", "ts": 3}},
        ),
    ]
    mg_sleep_and_assert_collection(replicas, partial(show_replicas, main_cursor))
    cursor = connect(host="localhost", port=7687).cursor()

    def check_data():
        return sorted(list(execute_and_fetch_all(cursor, "MATCH(n) RETURN count(*);")))

    mg_sleep_and_assert_collection([(1,)], check_data)
    cursor = connect(host="localhost", port=7688).cursor()

    def check_data():
        return sorted(list(execute_and_fetch_all(cursor, "MATCH(n) RETURN count(*);")))

    mg_sleep_and_assert_collection([(1,)], check_data)


def test_show_instance(test_name):
    inner_instances_description = get_instances_description_no_setup(test_name=test_name)

    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)

    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    res = execute_and_fetch_all(coord_cursor_3, "SHOW INSTANCE")
    assert res == [("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "leader")]

    # Followers learn their bolt server from a log entry that may commit on them after the leader returns.
    coord_cursor_1 = connect(host="localhost", port=7690).cursor()
    mg_sleep_and_assert(
        [("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "follower")],
        partial(execute_and_fetch_all, coord_cursor_1, "SHOW INSTANCE"),
    )

    coord_cursor_2 = connect(host="localhost", port=7691).cursor()
    mg_sleep_and_assert(
        [("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "follower")],
        partial(execute_and_fetch_all, coord_cursor_2, "SHOW INSTANCE"),
    )

    data_1_cursor = connect(host="localhost", port=7687).cursor()
    with pytest.raises(Exception) as e:
        execute_and_fetch_all(data_1_cursor, "SHOW INSTANCE;")
    assert str(e.value) == "Only coordinator can run SHOW INSTANCE query."


def test_leadership_change_no_main(test_name):
    # Tests that the new leader will select new main even when it becomes leader without main instance
    # This situation could occur if leader died during the cluster setup or the user used `DEMOTE INSTANCE <instance-name>` query.
    # 1. run the cluster setup
    # 2. demote instance_3
    # 3. kill the leader
    # 4. assert we have main
    # 5. assert we have leader

    # 1.
    inner_instances_description = get_instances_description_no_setup(test_name=test_name)
    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)
    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    # 2.
    execute_and_fetch_all(coord_cursor_3, "DEMOTE INSTANCE instance_3")

    # 3.
    interactive_mg_runner.kill(inner_instances_description, "coordinator_3")

    # 4. and 5.
    coord_cursor_1 = connect(host="localhost", port=7690).cursor()
    mg_sleep_and_assert_eval_function(has_main, partial(show_instances, coord_cursor_1), time_between_attempt=3)
    mg_sleep_and_assert_eval_function(has_leader, partial(show_instances, coord_cursor_1), time_between_attempt=3)

    interactive_mg_runner.start(inner_instances_description, "coordinator_3")


def test_demote_promote(test_name):
    # Test that user can do manual failover.

    # 1. run the cluster setup
    # 2. instance_2 down all the time
    # 3. demote instance_3
    # 4. promote instance_1
    # 5. assert cluster state

    # 1.
    inner_instances_description = get_instances_description_no_setup(test_name=test_name)
    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)
    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    # 2.
    interactive_mg_runner.kill(inner_instances_description, "instance_2")

    # 3.
    execute_and_fetch_all(coord_cursor_3, "DEMOTE INSTANCE instance_3")

    # 4.
    execute_and_fetch_all(coord_cursor_3, "SET INSTANCE instance_1 to MAIN")

    # 5.
    leader_data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "main"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "down", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "replica"),
    ]
    mg_sleep_and_assert(leader_data, partial(show_instances, coord_cursor_3))


def test_yield_leadership(test_name):
    # Test that user can do manual failover.

    # 1.
    inner_instances_description = get_instances_description_no_setup(test_name=test_name)
    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)
    coord_cursor_1 = connect(host="localhost", port=7690).cursor()
    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    def get_leader():
        leaders = [instance[0] for instance in show_instances(coord_cursor_1) if instance[5] == "leader"]
        return leaders[0] if len(leaders) == 1 else None

    # 2. The leader resigns when asked directly.
    mg_sleep_and_assert("coordinator_3", get_leader)
    execute_and_fetch_all(coord_cursor_3, "YIELD LEADERSHIP")
    mg_sleep_and_assert_multiple(["coordinator_1", "coordinator_2"], [get_leader])

    # 3. A follower forwards the request to the leader, which then resigns.
    resigned_leader = get_leader()
    execute_and_fetch_all(coord_cursor_3, "YIELD LEADERSHIP")
    mg_sleep_and_assert_multiple(
        [name for name in ["coordinator_1", "coordinator_2", "coordinator_3"] if name != resigned_leader], [get_leader]
    )


def test_distributed_automatic_failover_mixed_cluster(test_name):
    inner_instances_description = get_instances_description_no_setup(test_name=test_name)

    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)

    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    for query in get_mixed_cluster_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    interactive_mg_runner.kill(inner_instances_description, "instance_3")

    expected_data_on_coord = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "main"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "down", "replica"),
    ]

    # Instance 2 needs to become main because instance 1 is async replica
    mg_sleep_and_assert(expected_data_on_coord, partial(show_instances, coord_cursor_3))


def test_coord_settings(test_name):
    # 1.
    inner_instances_description = get_instances_description_no_setup(test_name=test_name)
    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)
    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    coord_cursor_2 = connect(host="localhost", port=7692).cursor()
    coord_cursor_1 = connect(host="localhost", port=7692).cursor()
    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    enabled_reads_key = "enabled_reads_on_main"
    sync_failover_key = "sync_failover_only"
    max_failover_replica_lag = "max_failover_replica_lag"
    max_replica_read_lag = "max_replica_read_lag"
    deltas_batch_progress_size = "deltas_batch_progress_size"
    instance_down_timeout_sec = "instance_down_timeout_sec"
    instance_health_check_frequency_sec = "instance_health_check_frequency_sec"

    settings = dict(execute_and_fetch_all(coord_cursor_3, "SHOW COORDINATOR SETTINGS"))

    assert enabled_reads_key in settings, f"Missing setting key: {enabled_reads_key}"
    assert sync_failover_key in settings, f"Missing setting key: {sync_failover_key}"
    assert max_failover_replica_lag in settings, f"Missing setting key: {max_failover_replica_lag}"
    assert max_replica_read_lag in settings, f"Missing setting key: {max_replica_read_lag}"
    assert deltas_batch_progress_size in settings, f"Missing setting key: {deltas_batch_progress_size}"
    assert instance_down_timeout_sec in settings, f"Missing setting key: {instance_down_timeout_sec}"
    assert (
        instance_health_check_frequency_sec in settings
    ), f"Missing setting key: {instance_health_check_frequency_sec}"

    assert settings[enabled_reads_key] == "false"
    assert settings[sync_failover_key] == "true"
    assert settings[max_failover_replica_lag] == f"{2**64-1}"
    assert settings[max_replica_read_lag] == f"{2**64-1}"
    assert settings[deltas_batch_progress_size] == "100000"
    assert settings[instance_down_timeout_sec] == "5"
    assert settings[instance_health_check_frequency_sec] == "1"

    execute_and_fetch_all(coord_cursor_3, "SET COORDINATOR SETTING 'enabled_reads_on_main' to 'true'")

    # Check that the value is distributed between all coordinators
    settings = dict(execute_and_fetch_all(coord_cursor_3, "SHOW COORDINATOR SETTINGS"))
    assert settings[enabled_reads_key] == "true"
    assert settings[sync_failover_key] == "true"
    assert settings[max_failover_replica_lag] == f"{2**64-1}"
    assert settings[max_replica_read_lag] == f"{2**64-1}"
    settings = dict(execute_and_fetch_all(coord_cursor_2, "SHOW COORDINATOR SETTINGS"))
    assert settings[enabled_reads_key] == "true"
    assert settings[sync_failover_key] == "true"
    assert settings[max_failover_replica_lag] == f"{2**64-1}"
    assert settings[max_replica_read_lag] == f"{2**64-1}"
    settings = dict(execute_and_fetch_all(coord_cursor_1, "SHOW COORDINATOR SETTINGS"))
    assert settings[enabled_reads_key] == "true"
    assert settings[sync_failover_key] == "true"
    assert settings[max_failover_replica_lag] == f"{2**64-1}"
    assert settings[max_replica_read_lag] == f"{2**64-1}"
    assert settings[deltas_batch_progress_size] == "100000"

    execute_and_fetch_all(coord_cursor_3, "SET COORDINATOR SETTING 'sync_failover_only' to 'false'")
    execute_and_fetch_all(coord_cursor_3, "SET COORDINATOR SETTING 'enabled_reads_on_main' to 'false'")
    execute_and_fetch_all(coord_cursor_3, "SET COORDINATOR SETTING 'max_failover_replica_lag' to '25'")
    execute_and_fetch_all(coord_cursor_3, "SET COORDINATOR SETTING 'max_replica_read_lag' to '10'")
    execute_and_fetch_all(coord_cursor_3, "SET COORDINATOR SETTING 'deltas_batch_progress_size' to '10000'")
    execute_and_fetch_all(coord_cursor_3, "SET COORDINATOR SETTING 'instance_down_timeout_sec' to '15'")
    execute_and_fetch_all(coord_cursor_3, "SET COORDINATOR SETTING 'instance_health_check_frequency_sec' to '3'")
    settings = dict(execute_and_fetch_all(coord_cursor_3, "SHOW COORDINATOR SETTINGS"))
    assert settings[enabled_reads_key] == "false"
    assert settings[sync_failover_key] == "false"
    assert settings[max_failover_replica_lag] == "25"
    assert settings[max_replica_read_lag] == "10"
    assert settings[deltas_batch_progress_size] == "10000"
    assert settings[instance_down_timeout_sec] == "15"
    assert settings[instance_health_check_frequency_sec] == "3"
    settings = dict(execute_and_fetch_all(coord_cursor_2, "SHOW COORDINATOR SETTINGS"))
    assert settings[enabled_reads_key] == "false"
    assert settings[sync_failover_key] == "false"
    assert settings[max_failover_replica_lag] == "25"
    assert settings[max_replica_read_lag] == "10"
    assert settings[deltas_batch_progress_size] == "10000"
    assert settings[instance_down_timeout_sec] == "15"
    assert settings[instance_health_check_frequency_sec] == "3"
    settings = dict(execute_and_fetch_all(coord_cursor_1, "SHOW COORDINATOR SETTINGS"))
    assert settings[enabled_reads_key] == "false"
    assert settings[sync_failover_key] == "false"
    assert settings[max_failover_replica_lag] == "25"
    assert settings[max_replica_read_lag] == "10"
    assert settings[deltas_batch_progress_size] == "10000"
    assert settings[instance_down_timeout_sec] == "15"
    assert settings[instance_health_check_frequency_sec] == "3"

    # 0 is not the usual "disable the scheduler" value here: a coordinator that never health-checks cannot detect
    # failure, and StartStateCheck() aborts on it. The rejection happens before the Raft commit, so the previously
    # committed value must still be readable afterwards.
    with pytest.raises(Exception) as e:
        execute_and_fetch_all(coord_cursor_3, "SET COORDINATOR SETTING 'instance_health_check_frequency_sec' to '0'")
    assert "Invalid argument detected while trying to update setting instance_health_check_frequency_sec" in str(
        e.value
    )
    settings = dict(execute_and_fetch_all(coord_cursor_3, "SHOW COORDINATOR SETTINGS"))
    assert settings[instance_health_check_frequency_sec] == "3"


def test_update_config(test_name):
    inner_instances_description = get_instances_description_no_setup(test_name=test_name)
    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)

    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]

    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_3))

    execute_and_fetch_all(coord_cursor_3, "UPDATE CONFIG FOR COORDINATOR 1 {'bolt_server': '127.0.0.1:7690'}")
    execute_and_fetch_all(coord_cursor_3, "UPDATE CONFIG FOR COORDINATOR 2 {'bolt_server': '127.0.0.1:7691'}")
    execute_and_fetch_all(coord_cursor_3, "UPDATE CONFIG FOR COORDINATOR 3 {'bolt_server': '127.0.0.1:7692'}")
    execute_and_fetch_all(coord_cursor_3, "UPDATE CONFIG FOR INSTANCE instance_1 {'bolt_server': '127.0.0.1:7687'}")
    execute_and_fetch_all(coord_cursor_3, "UPDATE CONFIG FOR INSTANCE instance_2 {'bolt_server': '127.0.0.1:7688'}")
    execute_and_fetch_all(coord_cursor_3, "UPDATE CONFIG FOR INSTANCE instance_3 {'bolt_server': '127.0.0.1:7689'}")

    data = [
        ("coordinator_1", "127.0.0.1:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "127.0.0.1:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "127.0.0.1:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "127.0.0.1:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "127.0.0.1:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "127.0.0.1:7689", "", "localhost:10013", "up", "main"),
    ]
    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_3))

    data_1_cursor = connect(host="localhost", port=7687).cursor()
    with pytest.raises(Exception) as e:
        execute_and_fetch_all(data_1_cursor, "UPDATE CONFIG FOR COORDINATOR 1 {'bolt_server': '127.0.0.1:7690'}")
    assert str(e.value) == "Only coordinator can update config!"

    interactive_mg_runner.kill(inner_instances_description, "coordinator_1")
    coord_cursor_2 = connect(host="localhost", port=7691).cursor()
    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_2))
    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    mg_sleep_and_assert(data, partial(show_instances, coord_cursor_3))


def test_register_instance_while_no_main(test_name):
    # Goal: verify that REGISTER INSTANCE succeeds when there is no main in the cluster.
    # 1. Start cluster with 3 instances and 3 coordinators, instance_3 is main.
    # 2. Demote instance_3 so all instances are replicas — no main exists.
    # 3. Start a 4th data instance and register it on the coordinator.
    # 4. Promote instance_3 back to main.
    # 5. Verify SHOW INSTANCES shows all 4 data instances with correct roles.
    # 6. Verify SHOW REPLICAS on instance_3 (main) includes all 3 replicas.

    # 1
    inner_instances_description = get_instances_description_no_setup(test_name=test_name)
    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)

    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    initial_data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]
    mg_sleep_and_assert(initial_data, partial(show_instances, coord_cursor_3))

    # 2 — demote main so cluster has no main
    execute_and_fetch_all(coord_cursor_3, "DEMOTE INSTANCE instance_3;")

    all_replicas_data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "replica"),
    ]
    mg_sleep_and_assert(all_replicas_data, partial(show_instances, coord_cursor_3))

    # 3 — start a new data instance and register it while no main exists
    instance_4_description = {
        "instance_4": {
            "args": [
                "--bolt-port",
                "7693",
                "--log-level",
                "TRACE",
                "--management-port",
                "10014",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/instance_4.log",
            "data_directory": f"{get_data_path(file, test_name)}/instance_4",
            "setup_queries": [],
        },
    }
    interactive_mg_runner.start(instance_4_description, "instance_4")

    execute_and_fetch_all(
        coord_cursor_3,
        "REGISTER INSTANCE instance_4 WITH CONFIG "
        "{'bolt_server': 'localhost:7693', 'management_server': 'localhost:10014', 'replication_server': 'localhost:10004'};",
    )

    # 4 — promote instance_3 back to main
    execute_and_fetch_all(coord_cursor_3, "SET INSTANCE instance_3 TO MAIN;")

    # 5 — verify coordinator sees all 4 data instances with correct roles
    expected_instances = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
        ("instance_4", "localhost:7693", "", "localhost:10014", "up", "replica"),
    ]
    mg_sleep_and_assert(expected_instances, partial(show_instances, coord_cursor_3))

    # 6 — verify SHOW REPLICAS on main includes all 3 replicas
    main_cursor = connect(host="localhost", port=7689).cursor()
    expected_replicas = [
        (
            "instance_1",
            "localhost:10001",
            "sync",
            {"behind": None, "status": "ready", "ts": 0},
            {"memgraph": {"behind": 0, "status": "ready", "ts": 0}},
        ),
        (
            "instance_2",
            "localhost:10002",
            "sync",
            {"behind": None, "status": "ready", "ts": 0},
            {"memgraph": {"behind": 0, "status": "ready", "ts": 0}},
        ),
        (
            "instance_4",
            "localhost:10004",
            "sync",
            {"behind": None, "status": "ready", "ts": 0},
            {"memgraph": {"behind": 0, "status": "ready", "ts": 0}},
        ),
    ]
    mg_sleep_and_assert_collection(expected_replicas, partial(show_replicas, main_cursor))


def test_unregister_instance_while_no_main(test_name):
    # Goal: verify that UNREGISTER INSTANCE succeeds when there is no main in the cluster.
    # 1. Start cluster with 3 instances and 3 coordinators, instance_3 is main.
    # 2. Demote instance_3 so all instances are replicas — no main exists.
    # 3. Unregister instance_1 while no main exists.
    # 4. Promote instance_3 back to main.
    # 5. Verify SHOW INSTANCES no longer lists instance_1.
    # 6. Verify SHOW REPLICAS on instance_3 (main) only lists instance_2.

    # 1
    inner_instances_description = get_instances_description_no_setup(test_name=test_name)
    interactive_mg_runner.start_all(inner_instances_description, keep_directories=False)

    coord_cursor_3 = connect(host="localhost", port=7692).cursor()
    for query in get_default_setup_queries():
        execute_and_fetch_all(coord_cursor_3, query)

    initial_data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]
    mg_sleep_and_assert(initial_data, partial(show_instances, coord_cursor_3))

    # 2 — demote main so cluster has no main
    execute_and_fetch_all(coord_cursor_3, "DEMOTE INSTANCE instance_3;")

    all_replicas_data = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_1", "localhost:7687", "", "localhost:10011", "up", "replica"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "replica"),
    ]
    mg_sleep_and_assert(all_replicas_data, partial(show_instances, coord_cursor_3))

    # 3 — unregister instance_1 while no main exists
    execute_and_fetch_all(coord_cursor_3, "UNREGISTER INSTANCE instance_1;")

    # 4 — promote instance_3 back to main
    execute_and_fetch_all(coord_cursor_3, "SET INSTANCE instance_3 TO MAIN;")

    # 5 — verify coordinator no longer shows instance_1
    expected_instances = [
        ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "follower"),
        ("coordinator_2", "localhost:7691", "localhost:10112", "localhost:10122", "up", "follower"),
        ("coordinator_3", "localhost:7692", "localhost:10113", "localhost:10123", "up", "leader"),
        ("instance_2", "localhost:7688", "", "localhost:10012", "up", "replica"),
        ("instance_3", "localhost:7689", "", "localhost:10013", "up", "main"),
    ]
    mg_sleep_and_assert(expected_instances, partial(show_instances, coord_cursor_3))

    # 6 — verify SHOW REPLICAS on main only lists instance_2
    main_cursor = connect(host="localhost", port=7689).cursor()
    expected_replicas = [
        (
            "instance_2",
            "localhost:10002",
            "sync",
            {"behind": None, "status": "ready", "ts": 0},
            {"memgraph": {"behind": 0, "status": "ready", "ts": 0}},
        ),
    ]
    mg_sleep_and_assert_collection(expected_replicas, partial(show_replicas, main_cursor))


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-rA"]))
