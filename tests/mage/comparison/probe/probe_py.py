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

"""The C++ probe's procedures again, in Python.

Pairing these with `probe.*` prices the Python query module API against the C++
one on identical work, which is what decides whether a Python module is slow
because Python is slow or because the API crossing is expensive.
"""

import mgp


@mgp.read_proc
def noop() -> mgp.Record(value=int):
    return mgp.Record(value=0)


@mgp.read_proc
def scan_vertices(ctx: mgp.ProcCtx) -> mgp.Record(value=int):
    count = 0
    for _ in ctx.graph.vertices:
        count += 1
    return mgp.Record(value=count)


@mgp.read_proc
def scan_edges(ctx: mgp.ProcCtx) -> mgp.Record(value=int):
    count = 0
    for vertex in ctx.graph.vertices:
        for _ in vertex.out_edges:
            count += 1
    return mgp.Record(value=count)


@mgp.read_proc
def read_ids(ctx: mgp.ProcCtx) -> mgp.Record(value=int):
    """Reads one attribute per node, which is where a Python module crosses back
    into the engine for every value it touches."""
    total = 0
    for vertex in ctx.graph.vertices:
        total += vertex.id
    return mgp.Record(value=total)


@mgp.read_proc
def emit_ints(ctx: mgp.ProcCtx) -> mgp.Record(value=int):
    return [mgp.Record(value=vertex.id) for vertex in ctx.graph.vertices]


@mgp.read_proc
def emit_nodes(ctx: mgp.ProcCtx) -> mgp.Record(node=mgp.Vertex):
    return [mgp.Record(node=vertex) for vertex in ctx.graph.vertices]


@mgp.read_proc
def adjacency(ctx: mgp.ProcCtx) -> mgp.Record(value=int):
    """Builds the Python equivalent of the adjacency copy every classic MAGE
    C++ algorithm starts with, so the two view builds can be compared."""
    neighbours = {}
    for vertex in ctx.graph.vertices:
        neighbours[vertex.id] = [edge.to_vertex.id for edge in vertex.out_edges]
    return mgp.Record(value=sum(len(v) for v in neighbours.values()))
