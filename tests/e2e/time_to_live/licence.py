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

# TTL is an enterprise feature: it deletes nothing while the licence is invalid, and resumes once it is valid again.
# The instance is licensed through settings only, so a mismatched organization name makes it unlicensed.

import os
import sys
import time
from functools import partial
from unittest.mock import patch

import interactive_mg_runner
import pytest
from common import execute_and_fetch_all
from mg_utils import mg_sleep_and_assert

interactive_mg_runner.SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
interactive_mg_runner.PROJECT_DIR = os.path.normpath(
    os.path.join(interactive_mg_runner.SCRIPT_DIR, "..", "..", "..", "..")
)
interactive_mg_runner.BUILD_DIR = os.path.normpath(os.path.join(interactive_mg_runner.PROJECT_DIR, "build"))
interactive_mg_runner.MEMGRAPH_BINARY = os.path.normpath(os.path.join(interactive_mg_runner.BUILD_DIR, "memgraph"))

LICENSE_KEY = os.environ.get("MEMGRAPH_ENTERPRISE_LICENSE", "")
ORGANIZATION_NAME = os.environ.get("MEMGRAPH_ORGANIZATION_NAME", "")

pytestmark = pytest.mark.skipif(
    not (LICENSE_KEY and ORGANIZATION_NAME),
    reason="needs an enterprise license (MEMGRAPH_ENTERPRISE_LICENSE + MEMGRAPH_ORGANIZATION_NAME)",
)


@pytest.fixture(autouse=True)
def cleanup_after_test():
    yield
    interactive_mg_runner.kill_all(keep_directories=False)


def start_licensed_by_settings(test_name, extra_args=()):
    description = {
        "main": {
            "args": ["--bolt-port=7687", "--log-level=TRACE", *extra_args],
            "log_file": f"time_to_live/licence/{test_name}/main.log",
            "data_directory": f"time_to_live/licence/{test_name}/main",
        }
    }
    with patch.dict(os.environ):
        del os.environ["MEMGRAPH_ENTERPRISE_LICENSE"]
        del os.environ["MEMGRAPH_ORGANIZATION_NAME"]
        interactive_mg_runner.start(description, "main")
    cursor = interactive_mg_runner.MEMGRAPH_INSTANCES["main"].get_connection().cursor()
    set_organization_name(cursor, ORGANIZATION_NAME)
    execute_and_fetch_all(cursor, f"SET DATABASE SETTING 'enterprise.license' TO '{LICENSE_KEY}';")
    return cursor


def set_organization_name(cursor, organization_name):
    execute_and_fetch_all(cursor, f"SET DATABASE SETTING 'organization.name' TO '{organization_name}';")


def ttl_nodes(cursor):
    return execute_and_fetch_all(cursor, "MATCH (n:TTL) RETURN count(n);")[0][0]


def test_ttl_deletes_nothing_without_licence(request):
    cursor = start_licensed_by_settings(request.node.name)
    execute_and_fetch_all(cursor, 'ENABLE TTL EVERY "1s";')

    set_organization_name(cursor, ORGANIZATION_NAME + "-invalid")
    execute_and_fetch_all(cursor, "UNWIND range(1, 10) AS i CREATE (:TTL {ttl: 0});")
    time.sleep(3)
    assert ttl_nodes(cursor) == 10

    set_organization_name(cursor, ORGANIZATION_NAME)
    mg_sleep_and_assert(0, partial(ttl_nodes, cursor))


def test_ttl_on_resumed_tenant_deletes_nothing_without_licence(request):
    cursor = start_licensed_by_settings(request.node.name)
    execute_and_fetch_all(cursor, "CREATE DATABASE tenant;")
    execute_and_fetch_all(cursor, "USE DATABASE tenant;")
    execute_and_fetch_all(cursor, 'ENABLE TTL EVERY "1s";')
    execute_and_fetch_all(cursor, "USE DATABASE memgraph;")
    execute_and_fetch_all(cursor, "SUSPEND DATABASE tenant;")
    execute_and_fetch_all(cursor, "RESUME DATABASE tenant;")
    execute_and_fetch_all(cursor, "USE DATABASE tenant;")

    expiry = execute_and_fetch_all(cursor, "RETURN timestamp() + 10000000;")[0][0]
    execute_and_fetch_all(cursor, f"UNWIND range(1, 10) AS i CREATE (:TTL {{ttl: {expiry}}});")
    set_organization_name(cursor, ORGANIZATION_NAME + "-invalid")
    mg_sleep_and_assert(True, lambda: execute_and_fetch_all(cursor, "RETURN timestamp();")[0][0] > expiry + 2000000)
    assert ttl_nodes(cursor) == 10

    set_organization_name(cursor, ORGANIZATION_NAME)
    mg_sleep_and_assert(0, partial(ttl_nodes, cursor))


@pytest.mark.parametrize("on_disk_at_startup", [False, True])
def test_enable_ttl_refused_on_disk(request, on_disk_at_startup):
    extra_args = ["--storage-mode=ON_DISK_TRANSACTIONAL"] if on_disk_at_startup else []
    cursor = start_licensed_by_settings(request.node.name, extra_args)
    if not on_disk_at_startup:
        execute_and_fetch_all(cursor, "STORAGE MODE ON_DISK_TRANSACTIONAL;")
    with pytest.raises(Exception, match="TTL is not supported for the OnDisk storage mode"):
        execute_and_fetch_all(cursor, 'ENABLE TTL EVERY "1s";')

    execute_and_fetch_all(cursor, "UNWIND range(1, 10) AS i CREATE (:TTL {ttl: 0});")
    time.sleep(3)
    assert ttl_nodes(cursor) == 10


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-rA"]))
