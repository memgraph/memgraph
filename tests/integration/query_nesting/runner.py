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

"""No query a client can write may take the server down.

A query is walked recursively by many separate pieces of code: the parser, the
walk that builds the AST, several that plan and rewrite it, and the cursors that
run it. Each has to stop before the stack does, and each was given its stop only
after someone found the crash it allowed. Nothing says when the set is complete.

This asks the question that needs no such list. It drives a table of shapes, each
one large in a different way, and after each query asks only whether the server
is still there. A refusal is the right answer and so is an answer; what this is
looking for is a process that is gone.

Two things it is worth knowing before changing this file:

Every query gets a server of its own. An earlier version reused one to go
faster, and reported three deaths against queries that had not caused them: when
a query kills the server, the next connection is the one that notices.

The shapes are large along two different axes, and both are needed. A query can
be deeply nested, which is what most of the stops measure, or it can barely nest
and simply be enormous, which costs a frame per node or per operator just the
same. Dropping either axis leaves a family of crashes this cannot see.
"""

import argparse
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
PROJECT_DIR = os.path.normpath(os.path.join(SCRIPT_DIR, "..", "..", ".."))
sys.path.append(os.path.join(PROJECT_DIR, "tests", "e2e"))

import mgclient  # noqa: E402


def _nest(prefix, body, suffix, depth):
    return prefix * depth + body + suffix * depth


def _call_subquery(depth):
    inner = "RETURN 1 AS x"
    for _ in range(depth):
        inner = "CALL { " + inner + " } RETURN x"
    return inner


# Each entry turns a depth into a query. The comment says which walk it is meant
# to reach, so that a shape whose stop moves can be recognised rather than just
# re-tuned.
SHAPES = {
    # Nested: the depth of the tree is the depth of the text.
    "parens": lambda n: "RETURN " + _nest("(", "1", ")", n) + " AS v",
    "parens unaliased": lambda n: "RETURN " + _nest("(", "1", ")", n),
    "case": lambda n: "RETURN " + _nest("CASE WHEN true THEN ", "1", " END", n) + " AS v",
    "list literal": lambda n: "RETURN " + _nest("[", "1", "]", n) + " AS v",
    "map literal": lambda n: "RETURN " + _nest("{a: ", "1", "}", n) + " AS v",
    "function call": lambda n: "RETURN " + _nest("abs(", "1", ")", n) + " AS v",
    "list comprehension": lambda n: "RETURN " + _nest("[x IN [1] | ", "1", "]", n) + " AS v",
    "label negation": lambda n: "MATCH (m:" + "!" * n + "A) RETURN m",
    "label parens": lambda n: "MATCH (m:" + _nest("(", "A", ")", n) + ") RETURN m",
    "pattern parens": lambda n: "MATCH " + _nest("(", "(x)", ")", n) + " RETURN x",
    "call subquery": _call_subquery,
    "foreach": lambda n: _nest("FOREACH (a IN [1] | ", "CREATE ()", ")", n),
    "exists": lambda n: ("MATCH (x) WHERE " + _nest("EXISTS { MATCH (x) WHERE ", "true", " }", n) + " RETURN x"),
    # Large rather than nested: these cost a frame per node or per operator while
    # every stop that counts nesting reads them as one level deep.
    "with chain": lambda n: "WITH 1 AS v " + "WITH v AS v " * n + "RETURN v",
    "or chain": lambda n: "RETURN true" + " OR true" * n + " AS v",
    "and chain": lambda n: "RETURN true" + " AND true" * n + " AS v",
    "arithmetic chain": lambda n: "RETURN 1" + " + 1" * n + " AS v",
    "set chain": lambda n: "MATCH (a) " + "SET a.x = 1 " * n + "RETURN a",
    "optional match chain": lambda n: "MATCH (a) " + "OPTIONAL MATCH (a)-->(b) " * n + "RETURN a",
    "long pattern": lambda n: "MATCH (a)" + "-->()" * n + " RETURN a",
    # Large in a way that a count of what the client typed does not see. One
    # clause can make any number of operators, chains nest and their depths add,
    # and a deep expression can sit at the bottom of a long plan.
    "set items in one clause": lambda n: ("MATCH (a) SET " + ", ".join(["a.x = 1"] * n) + " RETURN a"),
    "creates in one clause": lambda n: "CREATE " + ", ".join(["()"] * n),
    "sets in a foreach body": lambda n: ("FOREACH (i IN [1] | " + " ".join(["SET i.x = 1"] * n) + ")"),
    "stacked or chains": lambda n: "RETURN " + _stacked_chains(n) + " AS v",
    "chain under a long plan": lambda n: (
        "MATCH (a) SET a.x = true" + " OR true" * (n // 2) + " " + "SET a.x = 1 " * (n // 4) + "RETURN a"
    ),
    # The text of an operand is read by the walk that names these operators, and
    # that walk is not the one the expression check covers.
    "regex operand": lambda n: "RETURN 'a' =~ " + _nest("(", "'a'", ")", n) + " AS r",
    "starts with operand": lambda n: "RETURN 'a' STARTS WITH " + _nest("(", "'a'", ")", n) + " AS r",
}


def _stacked_chains(total):
    """Four chains, each a quarter of the depth, nested one inside the next."""
    each = max(1, total // 4)
    expression = "true"
    for _ in range(4):
        expression = "(" + expression + " OR true" * each + ")"
    return expression


# Chosen to sit either side of where each family stops. Past the largest of
# these a query costs more to generate and parse than the coverage is worth, and
# the shapes are already refused well below it.
#
# The rungs are close together because a shape fails in a band rather than above
# a line: too small and it runs, too large and something refuses it first. Two
# shapes here were reported as crashes and read as safe on a coarser ladder,
# because their band fell between 1000 and 20000. A gap between rungs is a shape
# this cannot see.
DEPTHS = (1_000, 2_000, 8_000, 20_000, 32_000, 60_000)

# Some shapes are refused quickly and some are planned slowly, and a shape that
# takes a quarter of an hour at a depth buys nothing over the depth below it.
# The figure is where that shape stops being worth the wall clock rather than
# where it stops being interesting, so raising one costs only time.
#
# A long pattern is the worst: planning grows faster than the hop count, and
# 20000 hops did not finish in fifteen minutes. An OPTIONAL MATCH chain is the
# same story a decade milder.
SLOW_SHAPES = {
    "long pattern": 1_000,
    "optional match chain": 1_000,
    "exists": 20_000,
    "list comprehension": 20_000,
}

# A query this big tells us nothing a smaller one has not, and costs minutes.
MAX_QUERY_BYTES = 4 * 1024 * 1024


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Server:
    """One memgraph, with a data directory of its own."""

    def __init__(self, binary, directory):
        self.port = free_port()
        self.directory = directory
        self.log_path = os.path.join(directory, "server.log")
        self.log = open(self.log_path, "w")
        self.proc = subprocess.Popen(
            [
                binary,
                "--bolt-port",
                str(self.port),
                "--data-directory",
                os.path.join(directory, "data"),
                "--storage-properties-on-edges=true",
                "--storage-snapshot-on-exit=false",
                "--storage-wal-enabled=false",
                "--data-recovery-on-startup=false",
                "--telemetry-enabled=false",
            ],
            stdout=self.log,
            stderr=subprocess.STDOUT,
        )
        deadline = time.time() + 120
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"memgraph exited while starting, rc={self.proc.returncode}")
            try:
                mgclient.connect(host="127.0.0.1", port=self.port).close()
                return
            except Exception:
                time.sleep(0.2)
        raise RuntimeError("memgraph did not start in time")

    def alive(self):
        return self.proc.poll() is None

    def stop(self):
        if self.alive():
            self.proc.terminate()
            try:
                self.proc.wait(timeout=60)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        self.log.close()


def run_one(binary, query, workdir):
    """Runs one query on a server of its own; True when the server outlived it."""
    directory = os.path.join(workdir, "instance")
    shutil.rmtree(directory, ignore_errors=True)
    os.makedirs(directory)
    server = Server(binary, directory)
    try:
        try:
            connection = mgclient.connect(host="127.0.0.1", port=server.port)
            connection.autocommit = True
            # A cursor that pulls no row recurses no further than its first
            # pull, so a plan long enough to matter needs something to read.
            cursor = connection.cursor()
            cursor.execute("CREATE ()")
            try:
                cursor.fetchall()
            except Exception:
                pass
            cursor = connection.cursor()
            cursor.execute(query)
            try:
                cursor.fetchall()
            except Exception:
                pass
            connection.close()
        except Exception:
            # A refusal and a dropped connection look the same from here, so the
            # verdict comes from the process rather than from the client.
            pass
        time.sleep(0.5)
        return server.alive()
    finally:
        server.stop()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--memgraph", default=os.path.join(PROJECT_DIR, "build", "memgraph"))
    parser.add_argument("--shape", default=None, help="run one shape rather than all of them")
    args = parser.parse_args()

    workdir = tempfile.mkdtemp(prefix="memgraph_query_nesting_")
    shapes = SHAPES if args.shape is None else {args.shape: SHAPES[args.shape]}
    deaths = []
    ran = 0
    try:
        for name, build in shapes.items():
            ceiling = SLOW_SHAPES.get(name)
            for depth in DEPTHS:
                if ceiling is not None and depth > ceiling:
                    continue
                query = build(depth)
                if len(query) > MAX_QUERY_BYTES:
                    continue
                ran += 1
                started = time.time()
                survived = run_one(args.memgraph, query, workdir)
                took = time.time() - started
                if survived:
                    print(f"  ok    {name} at {depth} ({took:.0f}s)", flush=True)
                else:
                    deaths.append((name, depth))
                    print(f"  DIED  {name} at {depth} ({took:.0f}s)", flush=True)
    finally:
        shutil.rmtree(workdir, ignore_errors=True)

    print()
    if deaths:
        print(f"{len(deaths)} of {ran} queries killed the server:")
        for name, depth in deaths:
            print(f"  {name} at depth {depth}")
        sys.exit(1)
    print(f"{ran} queries, the server survived every one")


if __name__ == "__main__":
    main()
