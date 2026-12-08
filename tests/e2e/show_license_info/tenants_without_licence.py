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

# Multi-tenancy is an enterprise feature: without a valid licence, databases other than the default stay readable but
# refuse writes. The instance is licensed through settings only, so a mismatched organization name makes it unlicensed.

import glob
import os
import sys
from unittest.mock import patch

import interactive_mg_runner
import mgclient
import pytest
from neo4j import GraphDatabase
from neo4j.exceptions import ClientError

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


def execute(cursor, query):
    cursor.execute(query)
    return cursor.fetchall()


def set_organization_name(cursor, organization_name):
    execute(cursor, f"SET DATABASE SETTING 'organization.name' TO '{organization_name}';")


def refusal(cursor, query):
    try:
        execute(cursor, query)
    except mgclient.DatabaseError as error:
        return str(error)
    return None


def start_unlicensed(request):
    description = {
        "main": {
            "args": ["--bolt-port=7687", "--log-level=TRACE"],
            "log_file": f"show_license_info/tenants_without_licence/{request.node.name}/main.log",
            "data_directory": f"show_license_info/tenants_without_licence/{request.node.name}/main",
        }
    }
    with patch.dict(os.environ):
        del os.environ["MEMGRAPH_ENTERPRISE_LICENSE"]
        del os.environ["MEMGRAPH_ORGANIZATION_NAME"]
        procdirs = [
            os.path.join(interactive_mg_runner.BUILD_DIR, "query_modules"),
            os.path.join(interactive_mg_runner.SCRIPT_DIR, "procedures"),
        ]
        interactive_mg_runner.start(description, "main", procdir=",".join(procdirs))
    return description


def test_tenant_read_only_without_licence(request):
    description = start_unlicensed(request)
    connection = mgclient.connect(host="localhost", port=7687)
    connection.autocommit = True
    cursor = connection.cursor()
    execute(cursor, 'SET SESSION SETTING "log.failed_queries" TO "true";')
    set_organization_name(cursor, ORGANIZATION_NAME)
    execute(cursor, f"SET DATABASE SETTING 'enterprise.license' TO '{LICENSE_KEY}';")
    execute(cursor, "CREATE DATABASE tenant;")
    execute(cursor, "USE DATABASE tenant;")
    execute(cursor, "UNWIND range(1, 10) AS i CREATE ();")
    execute(cursor, 'SET PARAMETER tenant_parameter = "value";')
    execute(cursor, "USE DATABASE memgraph;")

    set_organization_name(cursor, ORGANIZATION_NAME + "-invalid")

    assert "tenant" in [row[0] for row in execute(cursor, "SHOW DATABASES;")]
    execute(cursor, "USE DATABASE tenant;")
    assert execute(cursor, "SHOW DATABASE;")[0][0] == "tenant"
    assert execute(cursor, "MATCH (n) RETURN count(n);")[0][0] == 10
    writes = [
        "CREATE ();",
        "CREATE INDEX ON :Label;",
        "CREATE CONSTRAINT ON (n:Label) ASSERT n.prop IS UNIQUE;",
        "STORAGE MODE IN_MEMORY_ANALYTICAL;",
        "DROP GRAPH;",
        "CREATE TRIGGER trigger ON () CREATE AFTER COMMIT EXECUTE RETURN 1;",
        'SET PARAMETER tenant_parameter = "value";',
        "UNSET PARAMETER tenant_parameter;",
        "DELETE ALL PARAMETERS;",
        "CALL schema.assert({}, {}) YIELD * RETURN *;",
        "SET GLOBAL TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;",
        "CREATE KAFKA STREAM stream TOPICS topic TRANSFORM transform.module BOOTSTRAP_SERVERS 'localhost:9092';",
        "CALL tenant_write.create_node() YIELD node RETURN node;",
    ]
    assert [
        (write, error)
        for write in writes
        if "read-only without a valid license" not in (error := refusal(cursor, write) or "")
    ] == []
    log_dir = os.path.join(
        interactive_mg_runner.BUILD_DIR, "e2e", "logs", os.path.dirname(description["main"]["log_file"])
    )
    with open(glob.glob(f"{log_dir}/main*.log")[0]) as log:
        assert 'query="CREATE INDEX ON :Label;"' in log.read()
    reads = [
        "SHOW TRIGGERS;",
        "SHOW STREAMS;",
        "RETURN 1;",
        "PROFILE RETURN 1;",
        "CREATE SNAPSHOT;",
        "DUMP DATABASE;",
        'SET GLOBAL PARAMETER global_parameter = "value";',
        "SHOW PARAMETERS;",
        "SHOW CONFIG;",
        "SHOW STORAGE INFO ON DATABASE tenant;",
        "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED;",
    ]
    assert [(read, error) for read in reads if (error := refusal(cursor, read))] == []
    reader = mgclient.connect(host="localhost", port=7687)
    reader.autocommit = True
    reader_cursor = reader.cursor()
    execute(reader_cursor, "USE DATABASE tenant;")
    reader.autocommit = False
    execute(reader_cursor, "MATCH (n) RETURN count(n);")
    with pytest.raises(mgclient.DatabaseError, match="read-only without a valid license"):
        execute(cursor, "CREATE INDEX ON :Label;")
    reader.rollback()
    with pytest.raises(mgclient.DatabaseError, match="read-only without a valid license"):
        execute(reader_cursor, "CREATE ();")
    reader.rollback()
    with GraphDatabase.driver("bolt://localhost:7687", auth=("", "")) as driver:
        with driver.session(database="tenant") as session:
            assert session.run("MATCH (n) RETURN count(n) AS count;").single()["count"] == 10
            with pytest.raises(ClientError, match="read-only without a valid license"):
                session.run("CREATE ();").consume()
    execute(cursor, "USE DATABASE memgraph;")
    execute(cursor, "CREATE ();")
    with pytest.raises(mgclient.DatabaseError, match="read-only without a valid license"):
        execute(cursor, "DELETE ALL PARAMETERS;")
    for change in ["CREATE DATABASE another;", "DROP DATABASE tenant;", "RENAME DATABASE tenant TO another;"]:
        with pytest.raises(mgclient.DatabaseError, match="Access to multi-tenancy requires"):
            execute(cursor, change)

    set_organization_name(cursor, ORGANIZATION_NAME)

    execute(cursor, "USE DATABASE tenant;")
    execute(cursor, "CREATE ();")
    assert execute(cursor, "MATCH (n) RETURN count(n);")[0][0] == 11
    assert "tenant_parameter" in [row[0] for row in execute(cursor, "SHOW PARAMETERS;")]


def test_user_sees_only_granted_tenants_without_licence(request):
    start_unlicensed(request)
    setup = mgclient.connect(host="localhost", port=7687)
    setup.autocommit = True
    setup_cursor = setup.cursor()
    set_organization_name(setup_cursor, ORGANIZATION_NAME)
    execute(setup_cursor, f"SET DATABASE SETTING 'enterprise.license' TO '{LICENSE_KEY}';")
    execute(setup_cursor, "CREATE USER owner IDENTIFIED BY 'owner';")
    execute(setup_cursor, "GRANT ALL PRIVILEGES TO owner;")
    execute(setup_cursor, "GRANT DATABASE * TO owner;")
    owner = mgclient.connect(host="localhost", port=7687, username="owner", password="owner")
    owner.autocommit = True
    cursor = owner.cursor()
    for tenant in ["granted", "hidden"]:
        execute(cursor, f"CREATE DATABASE {tenant};")
    execute(cursor, "CREATE USER alice IDENTIFIED BY 'alice';")
    execute(cursor, "GRANT MULTI_DATABASE_USE, MATCH, CREATE, STATS TO alice;")
    execute(cursor, "GRANT DATABASE granted TO alice;")

    set_organization_name(cursor, ORGANIZATION_NAME + "-invalid")

    alice = mgclient.connect(host="localhost", port=7687, username="alice", password="alice")
    alice.autocommit = True
    alice_cursor = alice.cursor()
    assert sorted(row[0] for row in execute(alice_cursor, "SHOW DATABASES;")) == ["granted", "memgraph"]
    execute(alice_cursor, "SHOW STORAGE INFO ON DATABASE granted;")
    with pytest.raises(mgclient.DatabaseError, match="not authorized"):
        execute(alice_cursor, "SHOW STORAGE INFO ON DATABASE hidden;")
    with pytest.raises(mgclient.DatabaseError, match="not authorized"):
        execute(alice_cursor, "USE DATABASE hidden;")
    execute(alice_cursor, "USE DATABASE granted;")
    assert execute(alice_cursor, "SHOW CURRENT USER;")[0][0] == "alice"
    execute(alice_cursor, "SET PASSWORD TO 'alice2' REPLACE 'alice';")
    execute(cursor, "USE DATABASE granted;")
    execute(cursor, "CREATE USER bob;")
    assert execute(alice_cursor, "MATCH (n) RETURN count(n);")[0][0] == 0
    with pytest.raises(mgclient.DatabaseError, match="read-only without a valid license"):
        execute(alice_cursor, "CREATE ();")


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-rA"]))
