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

# A snapshot interrupted by the process being killed leaves only temporary files behind, and the next start deletes
# them and recovers from the last complete snapshot. tests/e2e/no_space_preload.so blocks fsync on snapshot files
# while its stall trigger file exists, so the instance is killed with the snapshot written but not yet complete.

import glob
import os
import shutil
import sys
import threading
import time

import interactive_mg_runner
import pytest
from common import connect, execute_and_fetch_all, get_data_path, get_logs_path
from neo4j import GraphDatabase

interactive_mg_runner.SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
interactive_mg_runner.PROJECT_DIR = os.path.normpath(
    os.path.join(interactive_mg_runner.SCRIPT_DIR, "..", "..", "..", "..")
)
interactive_mg_runner.BUILD_DIR = os.path.normpath(os.path.join(interactive_mg_runner.PROJECT_DIR, "build"))
interactive_mg_runner.MEMGRAPH_BINARY = os.path.normpath(os.path.join(interactive_mg_runner.BUILD_DIR, "memgraph"))

FILE = "snapshot_interrupted"
PRELOAD_LIBRARY = os.path.normpath(os.path.join(interactive_mg_runner.SCRIPT_DIR, "..", "no_space_preload.so"))
NODE_COUNT = 20000


@pytest.fixture(autouse=True)
def cleanup_after_test():
    yield
    interactive_mg_runner.kill_all(keep_directories=False)


@pytest.fixture
def test_name(request):
    return request.node.name


def instance_description(test_name, parallel, recover):
    return {
        "main": {
            "args": [
                "--log-level=TRACE",
                f"--data-recovery-on-startup={str(recover).lower()}",
                "--storage-snapshot-interval-sec=3600",
                "--storage-snapshot-on-exit=false",
                f"--storage-parallel-snapshot-creation={str(parallel).lower()}",
                "--storage-snapshot-thread-count=4",
                "--storage-items-per-batch=100",
            ],
            "log_file": f"{get_logs_path(FILE, test_name)}/main.log",
            "data_directory": get_data_path(FILE, test_name),
            "setup_queries": [],
        },
    }


def snapshot_files(snapshot_directory):
    return {name for name in os.listdir(snapshot_directory) if os.path.isfile(os.path.join(snapshot_directory, name))}


def wait_for(predicate, describe, timeout_sec=30):
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.1)
    pytest.fail(f"Timed out waiting for the interrupted snapshot to appear: {describe()}")


def create_snapshot(outcome):
    # The neo4j driver releases the GIL while the query blocks on the stalled snapshot; mgclient doesn't.
    try:
        with GraphDatabase.driver("bolt://localhost:7687", auth=None) as driver:
            with driver.session() as session:
                outcome["result"] = session.run("CREATE SNAPSHOT").values()
    except Exception as e:
        outcome["error"] = repr(e)  # Expected once the instance is killed while the snapshot is stalled.


@pytest.mark.parametrize("parallel", [False, True], ids=["single_threaded", "parallel"])
def test_interrupted_snapshot_is_deleted_on_restart(test_name, parallel, monkeypatch):
    assert os.path.isfile(PRELOAD_LIBRARY), f"Missing {PRELOAD_LIBRARY}"
    data_directory = os.path.join(interactive_mg_runner.BUILD_DIR, "e2e", "data", get_data_path(FILE, test_name))
    snapshot_directory = os.path.join(data_directory, "snapshots")
    shutil.rmtree(data_directory, ignore_errors=True)
    trigger = os.path.join(interactive_mg_runner.BUILD_DIR, "e2e", "data", f"{FILE}_{test_name}_stall")
    if os.path.exists(trigger):
        os.remove(trigger)

    # The instance inherits the environment, so the shim is loaded but stays inert until the trigger exists.
    monkeypatch.setenv("LD_PRELOAD", PRELOAD_LIBRARY)
    monkeypatch.setenv("MG_TEST_STALL_TRIGGER", trigger)
    interactive_mg_runner.start(instance_description(test_name, parallel, recover=False), "main")
    monkeypatch.delenv("LD_PRELOAD")
    monkeypatch.delenv("MG_TEST_STALL_TRIGGER")

    cursor = connect(host="localhost", port=7687).cursor()
    execute_and_fetch_all(cursor, f"UNWIND range(1, {NODE_COUNT}) AS i CREATE (:Node {{id: i}})")
    execute_and_fetch_all(cursor, "CREATE SNAPSHOT")
    complete_snapshots = snapshot_files(snapshot_directory)
    assert len(complete_snapshots) == 1, complete_snapshots
    # CREATE SNAPSHOT skips an unchanged database. WAL is disabled, so this node is lost with the interrupted snapshot.
    execute_and_fetch_all(cursor, "CREATE (:Lost)")

    outcome = {}
    snapshot_thread = threading.Thread(target=create_snapshot, args=(outcome,), daemon=True)
    open(trigger, "w").close()
    try:
        snapshot_thread.start()

        def interrupted_files_present():
            tmp_files = glob.glob(os.path.join(snapshot_directory, "*.tmp"))
            parts = [path for path in tmp_files if "_part_" in os.path.basename(path)]
            return len(tmp_files) > len(parts) and (parts or not parallel)

        wait_for(
            interrupted_files_present, lambda: f"query outcome {outcome}, files {snapshot_files(snapshot_directory)}"
        )
        interactive_mg_runner.kill(instance_description(test_name, parallel, recover=False), "main")
    finally:
        os.remove(trigger)
        snapshot_thread.join(timeout=10)
    assert any(name.endswith(".tmp") for name in snapshot_files(snapshot_directory))

    interactive_mg_runner.start(instance_description(test_name, parallel, recover=True), "main")
    assert snapshot_files(snapshot_directory) == complete_snapshots

    cursor = connect(host="localhost", port=7687).cursor()
    assert execute_and_fetch_all(cursor, "MATCH (n) RETURN count(n)")[0][0] == NODE_COUNT
    snapshot_path = execute_and_fetch_all(cursor, "CREATE SNAPSHOT")[0][0]
    assert os.path.isfile(snapshot_path)
    assert not snapshot_path.endswith(".tmp")


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-rA"]))
