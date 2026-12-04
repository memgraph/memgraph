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

"""Call every read-only MAGE procedure that needs no arguments against each of
the graphs an algorithm is least likely to have been tried on, and sort what
comes back.

A procedure may rightly decline such a graph: a cyclic graph has no topological
order, and saying so is the correct answer. Two other outcomes are not answers.
A raw interpreter traceback tells the caller nothing they can act on. A result
field refusing the value put in it means the procedure computed an answer and
could not return it, which is the failure this sweep exists to catch, because a
whole number and a fraction are the same quantity to everything except the
field's declared type.

The last graph is the control. Without it no outcome has a meaning: a procedure
that answers nothing for every graph including that one is saying something
about itself rather than about degenerate graphs.

Run against a database with MAGE loaded:

    python3 sweep.py [bolt://host:port]

Exits non-zero when a result field refuses a value, or when a procedure starts
leaking a traceback that was not already leaking one.
"""

import re
import sys
from collections import defaultdict

from neo4j import GraphDatabase

DEFAULT_URI = "bolt://localhost:7687"

# Writes, or reaches outside the database, or runs a query handed to it.
EXCLUDED_MODULES = {
    "create",
    "merge",
    "set_property",
    "refactor",
    "do",
    "periodic",
    "csv_utils",
    "xml_module",
    "llm_util",
    "uuid_generator",
    "text_search",
    "vector_search",
    "migrate",
    "export_util",
    "import_util",
    "example_c",
    "example_cpp",
    "py_example",
    "rust_example",
    "convert_c",
    "mgps_cpp",
    "probe",
    "util_module",
    "date",
    "temporal",
    "text",
    "map",
    "collections",
}

CONTROL = "one edge (control)"
GRAPHS = [
    ("empty", []),
    ("one node", ["CREATE (:V {k: 1, emb: [1.0, 2.0], weight: 1.0})"]),
    ("no edges", ["UNWIND range(1, 5) AS i CREATE (:V {k: i, emb: [1.0, 2.0], weight: 1.0})"]),
    ("self loop only", ["CREATE (a:V {k: 1, emb: [1.0, 2.0], weight: 1.0}) CREATE (a)-[:R {weight: 1.0}]->(a)"]),
    (
        "two components",
        [
            "UNWIND range(1, 4) AS i CREATE (:V {k: i, emb: [1.0, 2.0], weight: 1.0})",
            "MATCH (a:V {k: 1}), (b:V {k: 2}) CREATE (a)-[:R {weight: 1.0}]->(b)",
            "MATCH (a:V {k: 3}), (b:V {k: 4}) CREATE (a)-[:R {weight: 1.0}]->(b)",
        ],
    ),
    (
        CONTROL,
        [
            "UNWIND range(1, 2) AS i CREATE (:V {k: i, emb: [1.0, 2.0], weight: 1.0})",
            "MATCH (a:V {k: 1}), (b:V {k: 2}) CREATE (a)-[:R {weight: 1.0}]->(b)",
        ],
    ),
]

# Procedures known to hand back a traceback for a graph like these. Each is a
# caller told nothing they can act on, and the list is here so that one more
# joining them shows up as a change rather than as part of the scenery.
LEAKS_A_TRACEBACK = {
    "meta_util.schema",
    "nxalg.core_number",
    "nxalg.flow_hierarchy",
    "nxalg.has_eulerian_path",
    "nxalg.is_arborescence",
    "nxalg.is_branching",
    "nxalg.is_chordal",
    "nxalg.is_distance_regular",
    "nxalg.is_eulerian",
    "nxalg.is_forest",
    "nxalg.is_semieulerian",
    "nxalg.is_strongly_regular",
    "nxalg.is_tree",
    "nxalg.k_components",
    "nxalg.local_efficiency",
    "nxalg.node_connectivity",
    "nxalg.non_randomness",
    "nxalg.reciprocity",
    "nxalg.topological_sort",
    "nxalg.wiener_index",
}


def required_arguments(signature: str) -> int:
    inside = signature[signature.find("(") + 1 : signature.find(")")]
    return 0 if not inside.strip() else sum(1 for part in inside.split(",") if "=" not in part)


def returns_fields(signature: str) -> bool:
    return signature.rsplit("::", 1)[-1].strip() not in ("()", "")


def classify(error: str) -> str:
    if "Traceback (most recent call last)" in error:
        return "traceback"
    if re.search(r"Unable to insert field", error):
        return "field refused the value"
    return "refusal in words"


def candidates(session):
    rows = session.run(
        "CALL mg.procedures() YIELD name, signature, is_write " "RETURN name, signature, is_write ORDER BY name"
    )
    for row in rows:
        module = row["name"].split(".")[0]
        if module in {"mg", "mgps"} or module in EXCLUDED_MODULES or row["is_write"]:
            continue
        if required_arguments(row["signature"]) != 0:
            continue
        yield row["name"], row["signature"]


def main(uri: str) -> int:
    driver = GraphDatabase.driver(uri, auth=None)
    outcomes = defaultdict(dict)
    try:
        with driver.session() as session:
            session.run("CALL mg.load_all()").consume()
            procedures = list(candidates(session))
        print(f"sweeping {len(procedures)} procedures over {len(GRAPHS)} graphs")

        for graph, setup in GRAPHS:
            with driver.session() as session:
                session.run("MATCH (n) DETACH DELETE n").consume()
                for statement in setup:
                    session.run(statement).consume()
            for name, signature in procedures:
                query = f"CALL {name}() YIELD * RETURN *" if returns_fields(signature) else f"CALL {name}()"
                try:
                    with driver.session() as session:
                        rows = list(session.run(query))
                    outcomes[name][graph] = ("answered", len(rows))
                except Exception as exc:  # noqa: BLE001 - every failure shape is a result here
                    text = str(exc)
                    error = text.split("} {")[1] if "} {" in text else text
                    outcomes[name][graph] = (classify(error), error)
                    try:
                        with driver.session() as probe:
                            probe.run("RETURN 1").single()
                    except Exception:
                        print(f"FAIL {name} on '{graph}' left the server unresponsive")
                        return 2
    finally:
        driver.close()

    refused_fields = []
    tracebacks = set()
    for name, results in outcomes.items():
        if results.get(CONTROL, ("",))[0] != "answered":
            continue
        for graph, (kind, detail) in results.items():
            if graph == CONTROL:
                continue
            if kind == "field refused the value":
                refused_fields.append((name, graph, str(detail)[:120]))
            elif kind == "traceback":
                tracebacks.add(name)

    answered_all = sum(1 for r in outcomes.values() if all(o[0] == "answered" for o in r.values()))
    print(f"answered every graph: {answered_all} of {len(outcomes)}")

    failures = 0
    for name, graph, detail in refused_fields:
        print(f"FAIL {name} computed an answer for '{graph}' and the field refused it: {detail}")
        failures += 1
    for name in sorted(tracebacks - LEAKS_A_TRACEBACK):
        print(f"FAIL {name} hands back a traceback for a degenerate graph")
        failures += 1
    for name in sorted(LEAKS_A_TRACEBACK - tracebacks):
        print(f"note {name} no longer leaks a traceback; take it off the list")
    if not failures:
        print(f"ok, with {len(tracebacks)} procedures leaking a traceback as already recorded")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else DEFAULT_URI))
