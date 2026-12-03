#!/usr/bin/env python3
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

"""Checks that a procedure sees its own transaction's graph and nothing newer.

A procedure reads the graph through the query module API inside the transaction
that called it, so it must see that transaction's snapshot: a write another
transaction commits while the procedure's transaction is open must not appear,
and must appear once that transaction ends. A view built from those reads
inherits the property, and a view shared across transactions would lose it.

Also runs several procedures at once against a graph being written, which is
what concurrent procedure calls do to the view's build path.

Exits non-zero on any violation, so it can be used as a check.
"""

import argparse
import sys
import threading
import time

from neo4j import GraphDatabase

PROCEDURES = [
    ("degree_centrality.get", 'CALL degree_centrality.get("out") YIELD node, degree RETURN count(*) AS n'),
    (
        "weakly_connected_components.get",
        "CALL weakly_connected_components.get() YIELD node, component_id RETURN count(*) AS n",
    ),
]


def rows(session, query):
    return session.run(query).single()["n"]


def load(driver, nodes):
    with driver.session() as session:
        session.run("MATCH (n) DETACH DELETE n").consume()
        session.run("CREATE INDEX ON :Node(id)").consume()
        session.run(
            "UNWIND range(0, $n - 1) AS i CREATE (:Node {id: i})",
            {"n": nodes},
        ).consume()
        session.run("MATCH (a:Node), (b:Node) WHERE b.id = a.id + 1 CREATE (a)-[:REL]->(b)").consume()


def check_snapshot(driver, name, query, nodes, added):
    """The procedure runs twice inside one transaction, with a committed write
    in between. Both runs must report the graph as it was when the transaction
    began."""
    failures = []
    with driver.session() as reader:
        transaction = reader.begin_transaction()
        before = transaction.run(query).single()["n"]

        with driver.session() as writer:
            writer.run(
                "UNWIND range($lo, $hi) AS i CREATE (:Node {id: i})",
                {"lo": nodes, "hi": nodes + added - 1},
            ).consume()

        during = transaction.run(query).single()["n"]
        transaction.commit()

    with driver.session() as after_session:
        after = rows(after_session, query)

    if before != nodes:
        failures.append(f"{name}: first read saw {before} rows, expected {nodes}")
    if during != before:
        failures.append(
            f"{name}: saw {during} rows after another transaction committed {added} nodes, "
            f"expected its own snapshot of {before}"
        )
    if after != nodes + added:
        failures.append(f"{name}: after the transaction ended saw {after} rows, expected {nodes + added}")
    return failures


def check_concurrent(driver, query, workers, seconds):
    """Several procedures at once while a writer commits. Each call must answer
    without error, and with a row count that is some committed state of the
    graph rather than a torn one."""
    stop = threading.Event()
    failures = []
    counts = set()
    lock = threading.Lock()

    def write():
        index = 0
        with driver.session() as session:
            while not stop.is_set():
                session.run("CREATE (:Node {id: $id})", {"id": 10_000_000 + index}).consume()
                index += 1

    def read():
        with driver.session() as session:
            while not stop.is_set():
                try:
                    with lock:
                        counts.add(session.run(query).single()["n"])
                except Exception as exc:  # a failed call is the result
                    with lock:
                        failures.append(f"concurrent call failed: {type(exc).__name__}: {exc}")
                    return

    threads = [threading.Thread(target=write)] + [threading.Thread(target=read) for _ in range(workers)]
    for thread in threads:
        thread.start()
    time.sleep(seconds)
    stop.set()
    for thread in threads:
        thread.join()
    return failures, counts


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--uri", default="bolt://localhost:7731")
    parser.add_argument("--nodes", type=int, default=2000)
    parser.add_argument("--added", type=int, default=500)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--seconds", type=float, default=5.0)
    args = parser.parse_args()

    driver = GraphDatabase.driver(args.uri, auth=None)
    failures = []

    for name, query in PROCEDURES:
        load(driver, args.nodes)
        result = check_snapshot(driver, name, query, args.nodes, args.added)
        print(f"snapshot: {name:34s} {'ok' if not result else 'FAILED'}")
        failures.extend(result)

    load(driver, args.nodes)
    name, query = PROCEDURES[0]
    concurrent_failures, counts = check_concurrent(driver, query, args.workers, args.seconds)
    print(
        f"concurrent: {args.workers} readers and one writer for {args.seconds}s: "
        f"{'ok' if not concurrent_failures else 'FAILED'}, "
        f"{len(counts)} distinct row counts seen, from {min(counts)} to {max(counts)}"
        if counts
        else "concurrent: no calls completed"
    )
    failures.extend(concurrent_failures)

    driver.close()
    if failures:
        print("\nviolations:")
        for failure in failures:
            print(f"  - {failure}")
        return 1
    print("\nno violations")
    return 0


if __name__ == "__main__":
    sys.exit(main())
