#!/usr/bin/python3 -u

# Copyright 2021 Memgraph Ltd.
#
# Use of this software is governed by the Business Source License
# included in the file licenses/BSL.txt; by using this file, you agree to be bound by the terms of the Business Source
# License, and you may not use this file except in compliance with the Business Source License.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0, included in the file
# licenses/APL.txt.

import argparse
import atexit
import csv
import json
import os
import subprocess
import sys
import tempfile
import time

DEFAULT_DB = "memgraph"
SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
PROJECT_DIR = os.path.normpath(os.path.join(SCRIPT_DIR, "..", "..", ".."))
SIGNAL_SIGTERM = 15
BOLT_PORT = int(os.environ.get("MG_INTEGRATION_BOLT_PORT", 7687))
MONITORING_PORT = int(os.environ.get("MG_INTEGRATION_MONITORING_PORT", 7444))
METRICS_PORT = int(os.environ.get("MG_INTEGRATION_METRICS_PORT", 9091))
PORT_ARGS = [f"--bolt-port={BOLT_PORT}", f"--monitoring-port={MONITORING_PORT}", f"--metrics-port={METRICS_PORT}"]

QUERIES = [
    ("MATCH (n) DELETE n", {}),
    ("MATCH (n) DETACH DELETE n", {}),
    ("CREATE (n)", {}),
    ("CREATE (n {name: $name})", {"name": True}),
    ("CREATE (n {name: $name})", {"name": 5}),
    ("CREATE (n {name: $name})", {"name": 3.14}),
    ("CREATE (n {name: $name})", {"name": "nandare"}),
    ("CREATE (n {name: $name})", {"name": ["nandare", "hai hai hai"]}),
    ("CREATE (n {name: $name})", {"name": {"test": "ho ho ho"}}),
    ("CREATE (n {name: $name})", {"name": 5, "leftover": 42}),
    ("MATCH (n), (m) CREATE (n)-[:e {when: $when}]->(m)", {"when": 42}),
    ("MATCH (n) RETURN n", {}),
    ("MATCH (n), (m {type: $type}) RETURN count(n), count(m)", {"type": "dadada"}),
    (
        "MERGE (n) ON CREATE SET n.created = timestamp() "
        "ON MATCH SET n.lastSeen = timestamp() "
        "RETURN n.name, n.created, n.lastSeen",
        {},
    ),
    ("MATCH (n {value: $value}) SET n.value = 0 RETURN n", {"value": "nandare!"}),
    ("MATCH (n), (m) SET n.value = m.value", {}),
    ("MATCH (n {test: $test}) REMOVE n.value", {"test": 48}),
    ("MATCH (n), (m) REMOVE n.value, m.value", {}),
    ("CREATE INDEX ON :User (id)", {}),
    # Redaction must leave a query that merely looks like a credential clause alone:
    # "fireplace" ends in "replace". Expected back unchanged, like every other entry here.
    ("MATCH (n) WHERE n.description = 'the old fireplace' RETURN n", {}),
]

CREATE_DB_QUERIES = [
    ("CREATE DATABASE clean", {}),
]

# A credential written into the query text must not reach the audit log. The query runs
# exactly as spelled here and is expected back with the value redacted.
PASSWORD_SECRET = "s3cr3t-must-not-be-logged"
PASSWORD_QUERY = f"CREATE USER audited_user IDENTIFIED BY '{PASSWORD_SECRET}'"
PASSWORD_QUERY_REDACTED = "CREATE USER audited_user IDENTIFIED BY '****'"

AUTH_QUERIES = [
    ("CREATE USER admin", {}),
    ("CREATE USER user1", {}),
    ("CREATE USER user2", {}),
    ("GRANT IMPERSONATE_USER * TO USER admin", {}),
    ("GRANT MULTI_DATABASE_USE TO user1", {}),
    ("GRANT MULTI_DATABASE_USE TO user2", {}),
    ("GRANT DATABASE memgraph TO user1", {}),
    ("GRANT DATABASE memgraph TO user2", {}),
    (PASSWORD_QUERY, {}),
]

IMP_USER_QUERY = "RETURN 123"  # Used only to test if impersonation is audited correctly


def wait_for_server(port, delay=0.1):
    cmd = ["nc", "-z", "-w", "1", "127.0.0.1", str(port)]
    while subprocess.call(cmd) != 0:
        time.sleep(0.01)
    time.sleep(delay)


def gen_mt_queries(queries, db):
    out = []
    for query, params in queries:
        out.append((db, query, params))
    return out


def execute_test(memgraph_binary, tester_binary):
    storage_directory = tempfile.TemporaryDirectory()
    memgraph_args = [
        memgraph_binary,
        "--storage-properties-on-edges",
        "--data-directory",
        storage_directory.name,
        "--audit-enabled",
        "--log-level=TRACE",
        "--metrics-format=OpenMetrics",
        *PORT_ARGS,
    ]

    # Start the memgraph binary
    memgraph = subprocess.Popen(list(map(str, memgraph_args)))
    time.sleep(0.1)
    assert memgraph.poll() is None, "Memgraph process died prematurely!"
    wait_for_server(BOLT_PORT)

    # Register cleanup function
    @atexit.register
    def cleanup():
        memgraph.terminate()
        try:
            memgraph.wait(timeout=10)
        except subprocess.TimeoutExpired:
            memgraph.kill()
            memgraph.wait()
            assert False, "Memgraph process did not terminate in time"

    def execute_queries(queries, username=None, imp_user=None):
        for db, query, params in queries:
            print(query, params)
            args = [
                tester_binary,
                "--port",
                str(BOLT_PORT),
                "--query",
                query,
                "--use-db",
                db,
                "--params-json",
                json.dumps(params),
            ]
            if username is not None:
                args.append("--username")
                args.append(username)
            if imp_user is not None:
                args.append("--imp_user")
                args.append(imp_user)
            subprocess.run(args).check_returncode()

    # Test default db
    mt_queries = gen_mt_queries(QUERIES, DEFAULT_DB)

    # Execute all queries
    print("\033[1;36m~~ Starting query execution ~~\033[0m")
    execute_queries(mt_queries)
    print("\033[1;36m~~ Finished query execution ~~\033[0m\n")

    # Test new db
    print("\033[1;36m~~ Creating clean database ~~\033[0m")
    mt_queries2 = gen_mt_queries(CREATE_DB_QUERIES, DEFAULT_DB)
    execute_queries(mt_queries2)
    print("\033[1;36m~~ Finished creating clean database ~~\033[0m\n")

    # Execute all queries on clean database
    mt_queries3 = gen_mt_queries(QUERIES, "clean")
    print("\033[1;36m~~ Starting query execution on clean database ~~\033[0m")
    execute_queries(mt_queries3)
    print("\033[1;36m~~ Finished query execution on clean database ~~\033[0m\n")

    # Execute queries while impersonation users
    print("\033[1;36m~~ Starting query execution with user impersonation ~~\033[0m")
    auth_queries = gen_mt_queries(AUTH_QUERIES, DEFAULT_DB)
    execute_queries([auth_queries[0]])  # Make admin
    execute_queries(auth_queries[1:], "admin")  # Run other queries as admin
    users = ["admin", "user1", "user2"]
    for user in users:
        execute_queries([(DEFAULT_DB, IMP_USER_QUERY, {})], "admin", user)
    print("\033[1;36m~~ Finished query execution with user impersonation ~~\033[0m\n")

    # Close the memgraph process (flush the audit log)
    cleanup()

    # Verify the written log
    print("\033[1;36m~~ Starting log verification ~~\033[0m")
    audit_log_path = os.path.join(storage_directory.name, "audit", "audit.log")

    with open(audit_log_path) as f:
        raw_log = f.read()
    assert PASSWORD_SECRET not in raw_log, "Plaintext password reached the audit log"

    with open(audit_log_path) as f:
        reader = csv.reader(
            f,
            delimiter=",",
            doublequote=False,
            escapechar="\\",
            lineterminator="\n",
            quotechar='"',
            quoting=csv.QUOTE_MINIMAL,
            skipinitialspace=False,
            strict=True,
        )
        queries = []
        user_i = 0
        for line in reader:
            timestamp, address, username, database, query, params = line
            params = json.loads(params)
            print(database, query, params)
            # Skip all databases switching queries
            if query.startswith("USE DATABASE"):
                continue
            # Special case used to verify user impersonation
            if query == IMP_USER_QUERY:
                assert (
                    username == users[user_i]
                ), f"Logged incorrect user. Expecting '{users[user_i]}'; got '{username}'"
                user_i = user_i + 1
                continue
            # Append to list of all queries
            queries.append((database, query, params))

        assert user_i == len(users), f"Expected to impersonate {len(users)} users, actually logged {user_i}"
        # Combine all queries executed
        all_queries = mt_queries
        all_queries += mt_queries2
        all_queries += mt_queries3
        all_queries += auth_queries
        # Executed with the credential, expected back without it.
        all_queries = [
            (db, PASSWORD_QUERY_REDACTED if query == PASSWORD_QUERY else query, params)
            for db, query, params in all_queries
        ]
        assert queries == all_queries, f"Logged queries:\n{queries}\ndon't match executed queries:\n{all_queries}\n"
    print("\033[1;36m~~ Finished log verification ~~\033[0m\n")


if __name__ == "__main__":
    memgraph_binary = os.path.join(PROJECT_DIR, "build", "memgraph")
    tester_binary = os.path.join(PROJECT_DIR, "build", "tests", "integration", "audit", "tester")

    parser = argparse.ArgumentParser()
    parser.add_argument("--memgraph", default=memgraph_binary)
    parser.add_argument("--tester", default=tester_binary)
    args = parser.parse_args()

    execute_test(args.memgraph, args.tester)

    sys.exit(0)
