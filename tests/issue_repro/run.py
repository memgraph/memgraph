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

"""Run the minimal issue reproductions in tests/issue_repro/cases.py.

One server per case, with a fresh data directory and no durability, so a case
that kills the server cannot change what a later case observes. A case whose
expectation holds is reported PASS (the defect is gone); one whose expectation
fails is reported FAIL with what came back instead.

Usage:
  python3 run.py --binary /path/to/memgraph [--issue 5489 ...]

Needs the mgclient python module; tests/ve3 already has it:
  tests/ve3/bin/python3 tests/issue_repro/run.py --binary build/memgraph
"""

import argparse
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import mgclient  # noqa: E402
from cases import CASES  # noqa: E402


def free_port(start=7700):
    for p in range(start, start + 500):
        s = socket.socket()
        try:
            s.bind(("127.0.0.1", p))
            return p
        except OSError:
            continue
        finally:
            s.close()
    raise RuntimeError("no free port")


class Server:
    """A memgraph started for a single case, with its exit status captured."""

    def __init__(self, binary, workdir):
        self.port = free_port()
        self.dir = workdir
        self.log_path = os.path.join(self.dir, "server.log")
        self.log = open(self.log_path, "w")
        self.proc = subprocess.Popen(
            [
                binary,
                "--bolt-port",
                str(self.port),
                "--data-directory",
                os.path.join(self.dir, "data"),
                # Edge properties: most of these reproductions put properties on edges.
                "--storage-properties-on-edges=true",
                "--storage-snapshot-on-exit=false",
                "--storage-wal-enabled=false",
                "--data-recovery-on-startup=false",
                "--telemetry-enabled=false",
                "--query-execution-timeout-sec=120",
            ],
            stdout=self.log,
            stderr=subprocess.STDOUT,
        )
        self._wait_up()

    def _wait_up(self, timeout=90):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"server exited during startup, rc={self.proc.returncode}")
            try:
                conn = mgclient.connect(host="127.0.0.1", port=self.port)
                cur = conn.cursor()
                cur.execute("RETURN 1")
                cur.fetchall()
                conn.close()
                return
            except Exception:
                time.sleep(0.2)
        raise RuntimeError("server did not accept connections in time")

    def alive(self):
        return self.proc.poll() is None

    def run(self, query, params=None):
        """Returns ("rows", list) | ("error", message) | ("crash", signal)."""
        if not self.alive():
            return ("crash", self.proc.returncode)
        try:
            conn = mgclient.connect(host="127.0.0.1", port=self.port)
            conn.autocommit = True
            cur = conn.cursor()
            cur.execute(query, params) if params else cur.execute(query)
            try:
                rows = cur.fetchall()
            except Exception:
                rows = []
            conn.close()
            return ("rows", rows)
        except Exception as e:  # noqa: BLE001
            # Distinguish a query error from the server dying under the query.
            time.sleep(1.0)
            if not self.alive():
                return ("crash", self.proc.returncode)
            return ("error", f"{type(e).__name__}: {e}")

    def stop(self):
        if self.alive():
            self.proc.terminate()
            try:
                self.proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        self.log.close()


def render(probe):
    """Expand the generated probes that are too long to inline."""
    if probe.startswith("__NEST__"):
        n = int(probe[len("__NEST__") :])
        return "RETURN " + "(" * n + "1" + ")" * n + " AS v;"
    return probe


def judge(expect, outcome):
    """Returns (passed, explanation)."""
    kind, result = outcome
    want = expect[0]

    if kind == "crash":
        return False, f"server died, signal {-result if result and result < 0 else result}"

    if want == "no_rows":
        if kind == "rows":
            return (len(result) == 0, f"{len(result)} rows: {result[:5]}")
        return False, f"unexpected error: {result}"

    if want == "rows":
        if kind == "rows":
            return (len(result) == expect[1], f"{len(result)} rows, wanted {expect[1]}")
        return False, f"unexpected error: {result}"

    if want == "value":
        if kind != "rows":
            return False, f"unexpected error: {result}"
        if len(result) != 1 or len(result[0]) != 1:
            return False, f"wanted one value, got {result[:5]}"
        return (result[0][0] == expect[1], f"got {result[0][0]!r}, wanted {expect[1]!r}")

    if want == "error":
        if kind == "error":
            got = result.lower()
            return (expect[1].lower() in got, f"error did not mention {expect[1]!r}: {result}")
        return False, f"expected an error mentioning {expect[1]!r}, got {len(result)} rows"

    if want == "ok":
        if kind == "rows":
            return True, f"{len(result)} rows"
        return False, f"failed: {result}"

    raise AssertionError(f"unknown expectation {want}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", required=True)
    ap.add_argument("--issue", type=int, action="append", default=None)
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args()

    selected = [c for c in CASES if not args.issue or c["issue"] in args.issue]
    root = tempfile.mkdtemp(prefix="issue_repro_")
    passed = failed = 0
    failures = []

    try:
        for i, c in enumerate(selected):
            label = f"#{c['issue']} {c['title']}"
            workdir = os.path.join(root, f"{c['issue']}_{i}")
            os.makedirs(workdir)
            try:
                srv = Server(args.binary, workdir)
            except Exception as e:  # noqa: BLE001
                print(f"ERROR {label}\n    could not start a server: {e}")
                failed += 1
                failures.append(label)
                continue
            try:
                broken_setup = None
                for s in c["setup"]:
                    kind, res = srv.run(s)
                    if kind != "rows":
                        broken_setup = f"setup failed: {res}"
                        break
                if broken_setup:
                    print(f"ERROR {label}\n    {broken_setup}")
                    failed += 1
                    failures.append(label)
                    continue
                outcome = srv.run(render(c["probe"]), c["params"])
                ok, why = judge(c["expect"], outcome)
            finally:
                srv.stop()

            if ok:
                passed += 1
                print(f"PASS  {label}")
            else:
                failed += 1
                failures.append(label)
                print(f"FAIL  {label}\n    {why}")
                if args.verbose and c["note"]:
                    print(f"    note: {c['note']}")
    finally:
        shutil.rmtree(root, ignore_errors=True)

    print(f"\n{passed} passed, {failed} failed, {len(selected)} total")
    if failures:
        print("\nStill reproducing:")
        for f in failures:
            print(f"  {f}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
