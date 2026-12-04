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
import re
import sys
import time
import urllib.request
from functools import partial

import interactive_mg_runner
import pytest
from common import connect, execute_and_fetch_all, get_data_path, get_logs_path, show_instances
from mg_utils import mg_sleep_and_assert, mg_sleep_and_assert_eval_function

interactive_mg_runner.SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
interactive_mg_runner.PROJECT_DIR = os.path.normpath(
    os.path.join(interactive_mg_runner.SCRIPT_DIR, "..", "..", "..", "..")
)
interactive_mg_runner.BUILD_DIR = os.path.normpath(os.path.join(interactive_mg_runner.PROJECT_DIR, "build"))
interactive_mg_runner.MEMGRAPH_BINARY = os.path.normpath(os.path.join(interactive_mg_runner.BUILD_DIR, "memgraph"))

file = "instance_metrics"

METRICS_URL = "http://localhost:9095/metrics"
INSTANCES = ["instance_1", "instance_2", "instance_3"]
INSTANCE_METRICS_PORTS = {"instance_1": 9091, "instance_2": 9092, "instance_3": 9093}


def get_memgraph_instances_description(test_name: str):
    return {
        "instance_1": {
            "args": [
                "--bolt-port",
                "7688",
                "--log-level",
                "TRACE",
                "--metrics-port=9091",
                "--management-port",
                "10011",
                "--replication-restore-state-on-startup=true",
                "--data-recovery-on-startup=false",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/instance_1.log",
            "data_directory": f"{get_data_path(file, test_name)}/instance_1",
            "setup_queries": [],
        },
        "instance_2": {
            "args": [
                "--bolt-port",
                "7689",
                "--log-level",
                "TRACE",
                "--metrics-port=9092",
                "--management-port",
                "10012",
                "--replication-restore-state-on-startup=true",
                "--data-recovery-on-startup=false",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/instance_2.log",
            "data_directory": f"{get_data_path(file, test_name)}/instance_2",
            "setup_queries": [],
        },
        "instance_3": {
            "args": [
                "--bolt-port",
                "7687",
                "--log-level",
                "TRACE",
                "--metrics-port=9093",
                "--management-port",
                "10013",
                "--replication-restore-state-on-startup=true",
                "--data-recovery-on-startup=false",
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
                "--management-port",
                "10121",
                "--metrics-port=9095",
            ],
            "log_file": f"{get_logs_path(file, test_name)}/coordinator_1.log",
            "data_directory": f"{get_data_path(file, test_name)}/coordinator_1",
            "setup_queries": [
                "ADD COORDINATOR 1 WITH CONFIG {'bolt_server': 'localhost:7690', 'coordinator_server': 'localhost:10111', 'management_server': 'localhost:10121'}",
                "REGISTER INSTANCE instance_1 WITH CONFIG {'bolt_server': 'localhost:7688', 'management_server': 'localhost:10011', 'replication_server': 'localhost:10001'};",
                "REGISTER INSTANCE instance_2 WITH CONFIG {'bolt_server': 'localhost:7689', 'management_server': 'localhost:10012', 'replication_server': 'localhost:10002'};",
                "REGISTER INSTANCE instance_3 WITH CONFIG {'bolt_server': 'localhost:7687', 'management_server': 'localhost:10013', 'replication_server': 'localhost:10003'};",
                "SET INSTANCE instance_3 TO MAIN;",
            ],
        },
    }


def setup_test(test_name: str):
    interactive_mg_runner.start_all(get_memgraph_instances_description(test_name), keep_directories=False)
    return connect(host="localhost", port=7690).cursor()


@pytest.fixture(autouse=True)
def cleanup_after_test():
    yield
    interactive_mg_runner.kill_all(keep_directories=False)


@pytest.fixture
def test_name(request):
    return request.node.name


EXPECTED_INSTANCES = [
    ("coordinator_1", "localhost:7690", "localhost:10111", "localhost:10121", "up", "leader"),
    ("instance_1", "localhost:7688", "", "localhost:10011", "up", "replica"),
    ("instance_2", "localhost:7689", "", "localhost:10012", "up", "replica"),
    ("instance_3", "localhost:7687", "", "localhost:10013", "up", "main"),
]
UUID_LABEL = re.compile(r'uuid="([^"]*)"')
RAFT_GAUGE = re.compile(r"^memgraph_raft_(\w+) (\S+)$", re.MULTILINE)
REPLICATION_ROLE = re.compile(r'^memgraph_replication_role\{role="(\w+)"\} (\S+)$', re.MULTILINE)


def scrape_metrics(port: int = 9095):
    with urllib.request.urlopen(f"http://localhost:{port}/metrics") as response:
        return response.read().decode("utf-8")


def default_db_uuids():
    """The uuid label each instance presents for its default database.

    Label order within a series is not guaranteed, so match the labels independently.
    """
    uuids = {}
    for instance, port in INSTANCE_METRICS_PORTS.items():
        uuids[instance] = None
        for line in scrape_metrics(port).splitlines():
            if not line.startswith("memgraph_vertex_count{") or 'database="memgraph"' not in line:
                continue
            if match := UUID_LABEL.search(line):
                uuids[instance] = match.group(1)
                break
    return uuids


def show_instances_count():
    match = re.search(r"^memgraph_show_instances_total (\S+)$", scrape_metrics(), re.MULTILINE)
    assert match, "memgraph_show_instances_total not in scrape"
    return float(match.group(1))


def replication_roles(instances=INSTANCES):
    """The replication role each data instance reports about itself."""
    roles = {}
    for instance in instances:
        for role, value in REPLICATION_ROLE.findall(scrape_metrics(INSTANCE_METRICS_PORTS[instance])):
            if float(value) == 1:
                roles[instance] = role
    return roles


def gauge_value(instance, name):
    match = re.search(rf"^{name} (\S+)$", scrape_metrics(INSTANCE_METRICS_PORTS[instance]), re.MULTILINE)
    return float(match.group(1)) if match else None


def state_check_count(instance):
    pattern = rf'^memgraph_state_check_rpc_seconds_count\{{mg_instance="{instance}"\}} (\S+)$'
    match = re.search(pattern, scrape_metrics(), re.MULTILINE)
    return float(match.group(1)) if match else 0.0


def test_instance_metrics_present(test_name):
    cursor = setup_test(test_name)

    mg_sleep_and_assert(EXPECTED_INSTANCES, partial(show_instances, cursor))

    metrics = scrape_metrics()
    for instance in INSTANCES:
        assert f'memgraph_instance_up{{mg_instance="{instance}"}}' in metrics
        assert f'memgraph_instance_is_main{{mg_instance="{instance}"}}' in metrics
        assert f'memgraph_instance_last_response_seconds{{mg_instance="{instance}"}}' in metrics
        mg_sleep_and_assert_eval_function(lambda c: c > 0, partial(state_check_count, instance))

    assert 'memgraph_instance_is_leader{mg_instance="coordinator_1"}' in metrics


def test_state_check_series_survive_a_cluster_reset(test_name):
    cursor = setup_test(test_name)
    mg_sleep_and_assert(EXPECTED_INSTANCES, partial(show_instances, cursor))
    for instance in INSTANCES:
        mg_sleep_and_assert_eval_function(lambda c: c > 0, partial(state_check_count, instance))
    before = {instance: state_check_count(instance) for instance in INSTANCES}

    execute_and_fetch_all(cursor, "FORCE RESET CLUSTER STATE;")

    for _ in range(15):
        for instance in INSTANCES:
            assert state_check_count(instance) >= before[instance], f"{instance}'s state-check series was reset"
        time.sleep(0.2)


def test_show_instances_counter_counts_only_queries(test_name):
    cursor = setup_test(test_name)

    mg_sleep_and_assert(EXPECTED_INSTANCES, partial(show_instances, cursor))

    before = show_instances_count()
    assert show_instances_count() == before

    show_instances(cursor)
    assert show_instances_count() == before + 1


# A data instance joining the cluster adopts the main's default-database uuid, so every instance must
# present the same uuid label for database="memgraph". Before this was fixed each instance kept the
# uuid of its own discarded local default database, which made the series impossible to aggregate.
def test_default_db_uuid_label_agrees_across_instances(test_name):
    cursor = setup_test(test_name)

    mg_sleep_and_assert(EXPECTED_INSTANCES, partial(show_instances, cursor))

    # The replicas realign onto the main's uuid during system recovery, so retry until they
    # converge. Retrying on the dict means a timeout reports the uuids each instance presented.
    def agreed(uuids):
        return None not in uuids.values() and len(set(uuids.values())) == 1

    mg_sleep_and_assert_eval_function(agreed, default_db_uuids)

    # The entry id keys the families internally and must never reach a scrape.
    for port in INSTANCE_METRICS_PORTS.values():
        assert "mgentry" not in scrape_metrics(port)


def test_coordinator_reports_raft_progress(test_name):
    cursor = setup_test(test_name)
    mg_sleep_and_assert(EXPECTED_INSTANCES, partial(show_instances, cursor))

    raft = {name: float(value) for name, value in RAFT_GAUGE.findall(scrape_metrics())}

    assert raft.get("has_leader") == 1
    assert raft.get("term", 0) >= 1
    # A single coordinator has no followers to report.
    assert not re.search(r"^memgraph_raft_follower_", scrape_metrics(), re.MULTILINE)
    for port in INSTANCE_METRICS_PORTS.values():
        assert not re.search(r"^memgraph_raft_(term|has_leader|follower_)", scrape_metrics(port), re.MULTILINE)


# Each data instance reports its own role, so the gauges follow a failover without asking the coordinator.
def test_replication_role_follows_failover(test_name):
    instances = get_memgraph_instances_description(test_name)
    interactive_mg_runner.start_all(instances, keep_directories=False)
    cursor = connect(host="localhost", port=7690).cursor()
    mg_sleep_and_assert(EXPECTED_INSTANCES, partial(show_instances, cursor))
    assert replication_roles() == {"instance_1": "replica", "instance_2": "replica", "instance_3": "main"}

    interactive_mg_runner.kill(instances, "instance_3")
    survivors = ["instance_1", "instance_2"]
    mg_sleep_and_assert(["main", "replica"], lambda: sorted(replication_roles(survivors).values()))
    new_main = next(instance for instance, role in replication_roles(survivors).items() if role == "main")

    interactive_mg_runner.start(instances, "instance_3")
    mg_sleep_and_assert(
        ("up", "replica"), lambda: next(row[4:] for row in show_instances(cursor) if row[0] == "instance_3")
    )
    assert replication_roles(["instance_3"]) == {"instance_3": "replica"}
    mg_sleep_and_assert(1.0, partial(gauge_value, new_main, "memgraph_accepts_writes"))


# A main restarted while no coordinator is up keeps writes disabled, and its gauges say so.
def test_main_without_a_coordinator_does_not_accept_writes(test_name):
    instances = get_memgraph_instances_description(test_name)
    interactive_mg_runner.start_all(instances, keep_directories=False)
    cursor = connect(host="localhost", port=7690).cursor()
    mg_sleep_and_assert(EXPECTED_INSTANCES, partial(show_instances, cursor))
    mg_sleep_and_assert(1.0, partial(gauge_value, "instance_3", "memgraph_accepts_writes"))

    interactive_mg_runner.kill(instances, "coordinator_1")
    interactive_mg_runner.kill(instances, "instance_3")
    interactive_mg_runner.start(instances, "instance_3")

    mg_sleep_and_assert({"instance_3": "main"}, partial(replication_roles, ["instance_3"]))
    assert gauge_value("instance_3", "memgraph_accepts_writes") == 0.0


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-rA"]))
