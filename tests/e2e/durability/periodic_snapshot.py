# Copyright 2024 Memgraph Ltd.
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
import shutil
import sys
import threading
import time
from contextlib import contextmanager
from typing import Any, Dict
from unittest.mock import patch

import interactive_mg_runner
import pytest
from common import connect, execute_and_fetch_all, get_data_path, get_logs_path
from mg_utils import mg_sleep_and_assert_eval_function

interactive_mg_runner.SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
interactive_mg_runner.PROJECT_DIR = os.path.normpath(
    os.path.join(interactive_mg_runner.SCRIPT_DIR, "..", "..", "..", "..")
)
interactive_mg_runner.BUILD_DIR = os.path.normpath(os.path.join(interactive_mg_runner.PROJECT_DIR, "build"))
interactive_mg_runner.MEMGRAPH_BINARY = os.path.normpath(os.path.join(interactive_mg_runner.BUILD_DIR, "memgraph"))

FILE = "periodic_snapshot"


@pytest.fixture(autouse=True)
def cleanup_after_test(request):
    # Tests count log lines, so start without the logs of an earlier run.
    shutil.rmtree(
        os.path.join(interactive_mg_runner.BUILD_DIR, "e2e", "logs", get_logs_path(FILE, request.node.name)),
        ignore_errors=True,
    )
    yield
    interactive_mg_runner.kill_all(keep_directories=False)


@pytest.fixture
def test_name(request):
    return request.node.name


def snapshots_path(file, test_name):
    return os.path.join(interactive_mg_runner.BUILD_DIR, "e2e", "data", get_data_path(file, test_name), "snapshots")


def memgraph_instances(test_name, mode="IN_MEMORY_TRANSACTIONAL", file=FILE):
    assert mode == "IN_MEMORY_TRANSACTIONAL" or mode == "IN_MEMORY_ANALYTICAL"
    return {
        "no_flags": {
            "args": [
                "--log-level=TRACE",
                "--also-log-to-stderr",
                "--data-recovery-on-startup=false",
                "--storage-wal-enabled=false",
                "--storage-snapshot-interval-sec=0",
                "--storage-snapshot-retention-count=20",
                "--storage-mode",
                mode,
            ],
            "log_file": f"{get_logs_path(file, test_name)}/no_flags.log",
            "data_directory": get_data_path(file, test_name),
        },
        "sec_flag": {
            "args": [
                "--log-level=TRACE",
                "--also-log-to-stderr",
                "--data-recovery-on-startup=false",
                "--storage-snapshot-interval-sec=1",
                "--storage-snapshot-retention-count=20",
                "--storage-mode",
                mode,
            ],
            "log_file": f"{get_logs_path(file, test_name)}/sec_flag.log",
            "data_directory": get_data_path(file, test_name),
        },
        "interval_flag": {
            "args": [
                "--log-level=TRACE",
                "--also-log-to-stderr",
                "--data-recovery-on-startup=false",
                "--storage-snapshot-interval-sec=0",
                "--storage-snapshot-interval",
                "1",
                "--storage-snapshot-retention-count=20",
                "--storage-mode",
                mode,
            ],
            "log_file": f"{get_logs_path(file, test_name)}/interval_flag.log",
            "data_directory": get_data_path(file, test_name),
        },
        "both_flags": {
            "args": [
                "--log-level=TRACE",
                "--also-log-to-stderr",
                "--data-recovery-on-startup=false",
                "--storage-snapshot-interval-sec=1",
                "--storage-snapshot-interval",
                "1",
                "--storage-snapshot-retention-count=20",
                "--storage-mode",
                mode,
            ],
            "log_file": f"{get_logs_path(file, test_name)}/both_flags.log",
            "data_directory": get_data_path(file, test_name),
        },
    }


def number_of_snapshots(dir):
    try:
        entries = (os.path.join(dir, entry) for entry in os.listdir(dir))
        files = [f for f in entries if os.path.isfile(f) and not f.endswith(".tmp")]
        print(files)
        return len(files)
    except:
        return 0


def more_snapshots_than(dir, before):
    tries = 0
    while number_of_snapshots(dir) <= before and tries < 10:
        tries += 1
        time.sleep(1)
    return number_of_snapshots(dir) > before


def cron_fallback_log(seconds):
    return f"Until the license is valid, snapshots are taken every {seconds} seconds, starting at "


def next_snapshot_second(cursor):
    rows = execute_and_fetch_all(cursor, "SHOW NEXT SNAPSHOT;")
    return int(re.search(r"T\d\d:\d\d:(\d\d)", rows[0][1]).group(1))


# Need to constantly make changes to the database to trigger snapshots
class StoppableThread(threading.Thread):
    def __init__(self):
        # A daemon, so that a writer somehow left running cannot by itself keep
        # the interpreter from exiting. Stopping it remains the caller's job;
        # this only bounds what a missed stop costs.
        super().__init__(daemon=True)
        self._stop_event = threading.Event()

    def stop(self):
        self._stop_event.set()

    def run(self):
        connection = connect(host="localhost", port=7687)
        cursor = connection.cursor()
        while not self._stop_event.is_set():
            cursor.execute("CREATE ()")
            time.sleep(0.25)


@contextmanager
def writing_in_the_background():
    """Keep the database changing while the body runs, and stop on the way out.

    The assertions the body makes are about wall-clock timing, so they fail on
    a machine slow enough to miss a tick. Stopping the writer from here rather
    than after the last assertion is what keeps such a failure to the seconds
    it takes to reach: a writer still looping holds the interpreter open, and
    the run then ends at the harness timeout instead.
    """
    thread = StoppableThread()
    thread.start()
    try:
        yield thread
    finally:
        thread.stop()
        thread.join(timeout=30)


def main_test(snapshots_dir):
    # 1) pause scheduler
    # 2) check snapshots
    # 3) update scheduler to 1s
    # 4) wait n seconds
    # 5) update scheduler to 10s
    # 6) check there are now n more
    # 7) check until there is one more and timeout if not quick enough

    connection = connect(host="localhost", port=7687)
    cursor = connection.cursor()

    # 1
    execute_and_fetch_all(cursor, "SET DATABASE SETTING 'storage.snapshot.interval' TO '';")

    # 2
    n_snapshots1 = number_of_snapshots(snapshots_dir)

    # 3
    execute_and_fetch_all(cursor, "SET DATABASE SETTING 'storage.snapshot.interval' TO '*/1 * * * * *';")

    with writing_in_the_background():
        # 4
        time.sleep(5)

        # 5
        execute_and_fetch_all(cursor, "SET DATABASE SETTING 'storage.snapshot.interval' TO '5';")

        # 6
        n_snapshots2 = number_of_snapshots(snapshots_dir)
        assert n_snapshots1 + 7 >= n_snapshots2 >= n_snapshots1 + 4, f"Expected {n_snapshots1 + 5} got {n_snapshots2}"

        # 7
        tries = 0
        n_snapshots3 = n_snapshots2 + 1
        while n_snapshots3 > number_of_snapshots(snapshots_dir) and tries < 15:
            tries = tries + 1
            time.sleep(1)
        assert 2 < tries < 15, "Failed to wait for the next snapshot"
        # Test SHOW SNAPSHOTS (should return only existing snapshots)
        all_snapshots = execute_and_fetch_all(cursor, "SHOW SNAPSHOTS;")
        assert len(all_snapshots) == n_snapshots3  # Only existing snapshots

        # Test SHOW NEXT SNAPSHOT (should return only the next scheduled snapshot)
        next_snapshot = execute_and_fetch_all(cursor, "SHOW NEXT SNAPSHOT;")
        assert len(next_snapshot) == 1  # Should return exactly one row

        # Disable snapshots
        execute_and_fetch_all(cursor, "SET DATABASE SETTING 'storage.snapshot.interval' TO '';")

        # Test SHOW SNAPSHOTS (should still return existing snapshots)
        all_snapshots_after_disable = execute_and_fetch_all(cursor, "SHOW SNAPSHOTS;")
        assert len(all_snapshots_after_disable) == n_snapshots3  # Still the same existing snapshots

        # Test SHOW NEXT SNAPSHOT (should return no rows when no next snapshot is scheduled)
        next_snapshot_after_disable = execute_and_fetch_all(cursor, "SHOW NEXT SNAPSHOT;")
        assert len(next_snapshot_after_disable) == 0  # Should return no rows


def main_test_analytical(snapshots_dir, set):
    # 1 (optional) set interval to 1s
    # 2 check number of snapshots under analytical
    # 3 set to transactional
    # 4 check number of snapshots under tranasctional
    # 5 set to analytical
    # 6 check number of snapshots under analytical

    connection = connect(host="localhost", port=7687)
    cursor = connection.cursor()

    n_snapshots1 = number_of_snapshots(snapshots_dir)

    # 1
    if set:
        execute_and_fetch_all(cursor, "SET DATABASE SETTING 'storage.snapshot.interval' TO '1';")

    # 2
    time.sleep(2)
    assert number_of_snapshots(snapshots_dir) == n_snapshots1, "Got new snapshots even though in analytical"

    # 3
    execute_and_fetch_all(cursor, "STORAGE MODE IN_MEMORY_TRANSACTIONAL;")

    with writing_in_the_background():
        # 4
        time.sleep(2)
        assert (
            number_of_snapshots(snapshots_dir) > n_snapshots1
        ), "Didn't get new snapshots even though in transactional"

        # 5
        execute_and_fetch_all(cursor, "STORAGE MODE IN_MEMORY_ANALYTICAL;")

        # 6
        n_snapshots2 = number_of_snapshots(snapshots_dir)
        time.sleep(2)
        assert number_of_snapshots(snapshots_dir) == n_snapshots2, "Got new snapshots even though in analytical"


def test_a_failed_assertion_leaves_no_writer_running(test_name):
    """The writer stops however the body ends, so a failure costs seconds.

    The assertions here are about wall-clock timing, so they fail on a machine
    slow enough to miss a tick. A writer still looping when one does keeps the
    interpreter alive, and the run then ends at the harness timeout rather than
    at the assertion, spending the whole workload budget to report it.
    """
    interactive_mg_runner.start(memgraph_instances(test_name), "no_flags")
    try:
        writing = False
        with pytest.raises(AssertionError):
            with writing_in_the_background() as writer:
                writing = writer.is_alive()
                assert False, "as a missed tick would"

        assert writing, "the writer never ran, so this asks nothing"
        assert not writer.is_alive(), "the writer outlived the failure and would hold the interpreter open"
    finally:
        interactive_mg_runner.kill_all(keep_directories=False)


def test_no_flags(test_name):
    interactive_mg_runner.start(memgraph_instances(test_name), "no_flags")
    main_test(snapshots_path(FILE, test_name))
    interactive_mg_runner.kill_all(keep_directories=False)


def test_sec_flag(test_name):
    interactive_mg_runner.start(memgraph_instances(test_name), "sec_flag")
    main_test(snapshots_path(FILE, test_name))
    interactive_mg_runner.kill_all(keep_directories=False)


def test_interval_flag(test_name):
    interactive_mg_runner.start(memgraph_instances(test_name), "interval_flag")
    main_test(snapshots_path(FILE, test_name))
    interactive_mg_runner.kill_all(keep_directories=False)


def test_no_flags_analytical(test_name):
    interactive_mg_runner.start(memgraph_instances(test_name, "IN_MEMORY_ANALYTICAL"), "no_flags")
    main_test_analytical(snapshots_path(FILE, test_name), True)
    interactive_mg_runner.kill_all(keep_directories=False)


@pytest.mark.parametrize("set", [True, False])
def test_sec_flag_analytical(set, test_name):
    interactive_mg_runner.start(memgraph_instances(test_name, "IN_MEMORY_ANALYTICAL"), "sec_flag")
    main_test_analytical(snapshots_path(FILE, test_name), set)
    interactive_mg_runner.kill_all(keep_directories=False)


@pytest.mark.parametrize("set", [True, False])
def test_interval_flag_analytical(set, test_name):
    interactive_mg_runner.start(memgraph_instances(test_name, "IN_MEMORY_ANALYTICAL"), "interval_flag")
    main_test_analytical(snapshots_path(FILE, test_name), set)
    interactive_mg_runner.kill_all(keep_directories=False)


def test_cron_flag_without_license(test_name):
    """A cron schedule given at startup without a licence runs on its period, then on cron once a licence is set."""
    license_key = os.environ.get("MEMGRAPH_ENTERPRISE_LICENSE", "")
    organization_name = os.environ.get("MEMGRAPH_ORGANIZATION_NAME", "")
    if not (license_key and organization_name):
        pytest.skip("needs an enterprise license (MEMGRAPH_ENTERPRISE_LICENSE + MEMGRAPH_ORGANIZATION_NAME)")
    instance = {
        "cron_flag": {
            "args": [
                "--log-level=TRACE",
                "--also-log-to-stderr",
                "--data-recovery-on-startup=false",
                "--storage-snapshot-interval-sec=0",
                # Fires only in the first half of each minute; its period, a day's 43200 fires spread evenly, is 2 s.
                "--storage-snapshot-interval=0-29 * * * * *",
                "--storage-snapshot-retention-count=20",
            ],
            "log_file": f"{get_logs_path(FILE, test_name)}/cron_flag.log",
            "data_directory": get_data_path(FILE, test_name),
        }
    }
    with patch.dict(os.environ):
        del os.environ["MEMGRAPH_ENTERPRISE_LICENSE"]
        del os.environ["MEMGRAPH_ORGANIZATION_NAME"]
        interactive_mg_runner.start(instance, "cron_flag")
    snapshots_dir = snapshots_path(FILE, test_name)
    cursor = connect(host="localhost", port=7687).cursor()

    with writing_in_the_background():
        mg_sleep_and_assert_eval_function(
            lambda second: second >= 30, lambda: next_snapshot_second(cursor), max_duration=70, time_between_attempt=0.5
        )
        assert number_of_snapshots(snapshots_dir) > 0, "No snapshot on the cron period without a licence"

        execute_and_fetch_all(cursor, f"SET DATABASE SETTING 'organization.name' TO '{organization_name}';")
        execute_and_fetch_all(cursor, f"SET DATABASE SETTING 'enterprise.license' TO '{license_key}';")
        for _ in range(10):
            assert next_snapshot_second(cursor) < 30, "A licensed cron schedule outside the cron's seconds"
            time.sleep(0.5)
        before = number_of_snapshots(snapshots_dir)
        mg_sleep_and_assert_eval_function(
            lambda count: count > before, lambda: number_of_snapshots(snapshots_dir), max_duration=40
        )

    logs_dir = os.path.join(interactive_mg_runner.BUILD_DIR, "e2e", "logs", get_logs_path(FILE, test_name))
    logs = "".join(open(os.path.join(logs_dir, name)).read() for name in os.listdir(logs_dir))
    assert logs.count(cron_fallback_log(2)) == 1


def test_sec_interval_without_license(test_name):
    """Without a licence, a schedule in seconds still takes snapshots, and a cron schedule is refused."""
    instance = {
        "sec_interval_flag": {
            "args": [
                "--log-level=TRACE",
                "--also-log-to-stderr",
                "--data-recovery-on-startup=false",
                "--storage-snapshot-interval-sec=0",
                "--storage-snapshot-interval=1",
                "--storage-snapshot-retention-count=20",
            ],
            "log_file": f"{get_logs_path(FILE, test_name)}/sec_interval_flag.log",
            "data_directory": get_data_path(FILE, test_name),
        }
    }
    with patch.dict(os.environ):
        os.environ.pop("MEMGRAPH_ENTERPRISE_LICENSE", None)
        os.environ.pop("MEMGRAPH_ORGANIZATION_NAME", None)
        interactive_mg_runner.start(instance, "sec_interval_flag")
    cursor = connect(host="localhost", port=7687).cursor()

    with pytest.raises(Exception, match="a valid license is needed"):
        execute_and_fetch_all(cursor, "SET DATABASE SETTING 'storage.snapshot.interval' TO '*/1 * * * * *';")

    snapshots_dir = snapshots_path(FILE, test_name)
    with writing_in_the_background():
        tries = 0
        while number_of_snapshots(snapshots_dir) == 0 and tries < 10:
            tries += 1
            time.sleep(1)
        assert number_of_snapshots(snapshots_dir) > 0, "No snapshot from a schedule in seconds without a licence"


def test_cron_runs_on_its_period_after_license_lost(test_name):
    """Losing the licence moves cron snapshots onto the cron's period, logged once, and back to cron with the licence."""
    license_key = os.environ.get("MEMGRAPH_ENTERPRISE_LICENSE", "")
    organization_name = os.environ.get("MEMGRAPH_ORGANIZATION_NAME", "")
    if not (license_key and organization_name):
        pytest.skip("needs an enterprise license (MEMGRAPH_ENTERPRISE_LICENSE + MEMGRAPH_ORGANIZATION_NAME)")
    instance = {
        "cron_flag": {
            "args": [
                "--log-level=TRACE",
                "--also-log-to-stderr",
                "--data-recovery-on-startup=false",
                "--storage-snapshot-interval-sec=0",
                "--storage-snapshot-interval=300",
                "--storage-snapshot-retention-count=20",
            ],
            "log_file": f"{get_logs_path(FILE, test_name)}/cron_flag.log",
            "data_directory": get_data_path(FILE, test_name),
        }
    }
    with patch.dict(os.environ):
        del os.environ["MEMGRAPH_ENTERPRISE_LICENSE"]
        del os.environ["MEMGRAPH_ORGANIZATION_NAME"]
        interactive_mg_runner.start(instance, "cron_flag")
    snapshots_dir = snapshots_path(FILE, test_name)
    cursor = connect(host="localhost", port=7687).cursor()
    execute_and_fetch_all(cursor, f"SET DATABASE SETTING 'organization.name' TO '{organization_name}';")
    execute_and_fetch_all(cursor, f"SET DATABASE SETTING 'enterprise.license' TO '{license_key}';")
    execute_and_fetch_all(cursor, "SET DATABASE SETTING 'storage.snapshot.interval' TO '*/1 * * * * *';")

    with writing_in_the_background():
        assert more_snapshots_than(snapshots_dir, 0), "No snapshot while licensed"
        assert execute_and_fetch_all(cursor, "SHOW NEXT SNAPSHOT;")

        execute_and_fetch_all(cursor, "SET DATABASE SETTING 'enterprise.license' TO '';")
        assert execute_and_fetch_all(cursor, "SHOW NEXT SNAPSHOT;")
        before = number_of_snapshots(snapshots_dir)
        assert more_snapshots_than(snapshots_dir, before), "No snapshot on the cron period after the licence was lost"

        execute_and_fetch_all(cursor, f"SET DATABASE SETTING 'enterprise.license' TO '{license_key}';")
        before = number_of_snapshots(snapshots_dir)
        assert more_snapshots_than(snapshots_dir, before), "No snapshot after the license returned"

    # The log file name gains a date suffix, so read every file in the test's log directory.
    logs_dir = os.path.join(interactive_mg_runner.BUILD_DIR, "e2e", "logs", get_logs_path(FILE, test_name))
    logs = "".join(open(os.path.join(logs_dir, name)).read() for name in os.listdir(logs_dir))
    assert logs.count(cron_fallback_log(1)) == 1


def test_new_database_follows_runtime_interval(test_name):
    """A database created after the snapshot interval is changed at runtime uses the changed interval."""
    if not (os.environ.get("MEMGRAPH_ENTERPRISE_LICENSE") and os.environ.get("MEMGRAPH_ORGANIZATION_NAME")):
        pytest.skip("needs an enterprise license (MEMGRAPH_ENTERPRISE_LICENSE + MEMGRAPH_ORGANIZATION_NAME)")
    instance = {
        "runtime_interval": {
            "args": [
                "--log-level=TRACE",
                "--also-log-to-stderr",
                "--storage-snapshot-interval-sec=0",
                "--storage-snapshot-interval=300",
            ],
            "log_file": f"{get_logs_path(FILE, test_name)}/runtime_interval.log",
            "data_directory": get_data_path(FILE, test_name),
        }
    }
    interactive_mg_runner.start(instance, "runtime_interval")
    cursor = connect(host="localhost", port=7687).cursor()
    execute_and_fetch_all(cursor, "SET DATABASE SETTING 'storage.snapshot.interval' TO '1';")
    execute_and_fetch_all(cursor, "CREATE DATABASE tenant;")
    execute_and_fetch_all(cursor, "USE DATABASE tenant;")
    execute_and_fetch_all(cursor, "CREATE ();")

    tries = 0
    while not execute_and_fetch_all(cursor, "SHOW SNAPSHOTS;") and tries < 10:
        tries += 1
        time.sleep(1)
    assert execute_and_fetch_all(cursor, "SHOW SNAPSHOTS;"), "The new database kept the startup interval"


def test_resumed_database_follows_runtime_interval(test_name):
    """A database resumed after the snapshot interval is changed at runtime uses the changed interval."""
    if not (os.environ.get("MEMGRAPH_ENTERPRISE_LICENSE") and os.environ.get("MEMGRAPH_ORGANIZATION_NAME")):
        pytest.skip("needs an enterprise license (MEMGRAPH_ENTERPRISE_LICENSE + MEMGRAPH_ORGANIZATION_NAME)")
    instance = {
        "resumed_interval": {
            "args": [
                "--log-level=TRACE",
                "--also-log-to-stderr",
                "--storage-snapshot-interval-sec=0",
                "--storage-snapshot-interval=300",
            ],
            "log_file": f"{get_logs_path(FILE, test_name)}/resumed_interval.log",
            "data_directory": get_data_path(FILE, test_name),
        }
    }
    interactive_mg_runner.start(instance, "resumed_interval")
    cursor = connect(host="localhost", port=7687).cursor()
    execute_and_fetch_all(cursor, "CREATE DATABASE tenant;")
    execute_and_fetch_all(cursor, "SET DATABASE SETTING 'storage.snapshot.interval' TO '1';")
    execute_and_fetch_all(cursor, "SUSPEND DATABASE tenant;")
    execute_and_fetch_all(cursor, "RESUME DATABASE tenant;")
    execute_and_fetch_all(cursor, "USE DATABASE tenant;")
    resumed = len(execute_and_fetch_all(cursor, "SHOW SNAPSHOTS;"))
    execute_and_fetch_all(cursor, "CREATE ();")

    tries = 0
    while len(execute_and_fetch_all(cursor, "SHOW SNAPSHOTS;")) == resumed and tries < 10:
        tries += 1
        time.sleep(1)
    assert (
        len(execute_and_fetch_all(cursor, "SHOW SNAPSHOTS;")) > resumed
    ), "The resumed database kept the startup interval"


@pytest.mark.parametrize("interval", ["-1", "604801"])
def test_out_of_range_interval_flag_refused(interval, test_name):
    """A snapshot interval outside the allowed range stops startup."""
    instance = {
        "out_of_range_interval_flag": {
            "args": [
                "--log-level=TRACE",
                "--also-log-to-stderr",
                "--storage-snapshot-interval-sec=0",
                f"--storage-snapshot-interval={interval}",
            ],
            "log_file": f"{get_logs_path(FILE, test_name)}/out_of_range_interval_flag.log",
            "data_directory": get_data_path(FILE, test_name),
        }
    }
    with pytest.raises(AssertionError, match="failed to start"):
        interactive_mg_runner.start(instance, "out_of_range_interval_flag")
    logs_dir = os.path.join(interactive_mg_runner.BUILD_DIR, "e2e", "logs", get_logs_path(FILE, test_name))
    logs = "".join(open(os.path.join(logs_dir, name)).read() for name in os.listdir(logs_dir))
    assert "Snapshot interval must be between 0 and 604800 seconds." in logs


# Interface doesn't support failure, so can't reliably test if both flags cause a fault
# def test_both_flags(test_name):
#     interactive_mg_runner.start(memgraph_instances(test_name), "both_flags")
#     main_test(snapshots_path(FILE, test_name))
#     interactive_mg_runner.kill_all(keep_directories=False)


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-rA"]))
