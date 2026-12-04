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

"""Minimal reproductions for a batch of reported open issues.

Each case carries the smallest graph and query that still shows the defect, and
an expectation written as the CORRECT behaviour. A case that fails is a defect
still present; a case that passes has been fixed. `run.py` starts one server per
case so a crash cannot leak into the next.

Most probes are written so that a correct engine returns no rows: the query
asserts a property that holds for every graph, and any row is a counterexample.
That shape keeps a case independent of row ordering and of plan choice.
"""

# Expectation kinds:
#   rows(n)      exactly n rows
#   no_rows      zero rows
#   error(sub)   query must raise, with `sub` in the message
#   ok           query must succeed (any rows), server must survive
#   value(v)     single row, single column, equal to v

CASES = []


def case(issue, title, setup, probe, expect, note="", params=None, repo="memgraph"):
    CASES.append(
        dict(
            issue=issue,
            title=title,
            setup=setup,
            probe=probe,
            expect=expect,
            note=note,
            params=params,
            repo=repo,
        )
    )


# ---------------------------------------------------------------- deep paths

case(
    5489,
    "pruning BFS admits a closing hop the node filter rejects",
    ["CREATE (a:N {id:'A'})-[:R {rid:1}]->(b:N {id:'B'}), (b)-[:R {rid:2}]->(a);"],
    "MATCH (a:N) MATCH (a)-[:R*1..2 (r,n | n <> a)]-(b:N) WHERE b = a RETURN DISTINCT b.id AS b;",
    ("no_rows",),
    "The filter forbids arriving at a node equal to the source, so no endpoint can equal it. "
    "Dropping DISTINCT gives the right answer: DISTINCT is what selects the pruning operator.",
)

case(
    5489,
    "same expansion without DISTINCT (control, expected to pass)",
    ["CREATE (a:N {id:'A'})-[:R {rid:1}]->(b:N {id:'B'}), (b)-[:R {rid:2}]->(a);"],
    "MATCH (a:N) MATCH (a)-[:R*1..2 (r,n | n <> a)]-(b:N) WHERE b = a RETURN b.id AS b;",
    ("no_rows",),
    "Control for the case above. Pins that the depth-first walk is correct.",
)

case(
    5489,
    "pruning BFS emits the source with one bound node and no WHERE",
    ["CREATE (a:N {id:'A'})-[:R]->(b:N {id:'B'}), (b)-[:R]->(a);"],
    "MATCH (a:N {id:'A'}) MATCH (a)-[:R*1..2 (r,n | n <> a)]-(b) RETURN DISTINCT b.id AS b;",
    ("value", "B"),
    "Smaller than the reported form: one driving row, no WHERE, no edge properties. Returns A and "
    "B; only B is reachable without arriving at the source. The same query without DISTINCT "
    "returns B twice.",
)

case(
    5489,
    "pruning BFS emits the source when the filter rejects only at interior nodes",
    [
        "CREATE (s:S {id:'S'}), (x1:V {id:'x1'}), (x2:V {id:'x2'}), (u1:V {id:'u1'}), "
        "(s)-[:R {tag:'a1'}]->(x1), (x1)-[:R {tag:'a2'}]->(x2), "
        "(s)-[:R {tag:'b1'}]->(u1), (u1)-[:R {tag:'e'}]->(x2);"
    ],
    "MATCH (s:S) MATCH (s)-[:R*1..4 (r,n | NOT ((r.tag='e' AND n.id='u1') "
    "OR (r.tag='a2' AND n.id='x1')))]-(b) WITH DISTINCT b.id AS id "
    "WHERE id = 'S' RETURN 1 AS z;",
    ("no_rows",),
    "This filter never mentions the source and rejects the closed walk at interior nodes in "
    "either traversal direction, yet the source is still emitted. So the defect is not confined "
    "to the closing hop as the issue title has it: every hop of the far branch is checked in the "
    "direction the branch was built, not the direction the admitted walk crosses it. The DISTINCT "
    "is load-bearing, since it is what licenses the pruning operator.",
)

case(
    5489,
    "the interior-node filter without DISTINCT (control, expected to pass)",
    [
        "CREATE (s:S {id:'S'}), (x1:V {id:'x1'}), (x2:V {id:'x2'}), (u1:V {id:'u1'}), "
        "(s)-[:R {tag:'a1'}]->(x1), (x1)-[:R {tag:'a2'}]->(x2), "
        "(s)-[:R {tag:'b1'}]->(u1), (u1)-[:R {tag:'e'}]->(x2);"
    ],
    "MATCH (s:S) MATCH (s)-[:R*1..4 (r,n | NOT ((r.tag='e' AND n.id='u1') "
    "OR (r.tag='a2' AND n.id='x1')))]-(b) WITH b.id AS id WHERE id = 'S' RETURN 1 AS z;",
    ("no_rows",),
    "Control for the case above: the depth-first walk never reaches the source.",
)

case(
    5483,
    "an outer DISTINCT changes what COUNT {} counts",
    [
        "CREATE (a:N {id:'A'}), (b:N {id:'B'}), (c:N {id:'C'}), (d:N {id:'D'}), "
        "(a)-[:R {eid:1}]->(b), (a)-[:R {eid:2}]->(c), (b)-[:R {eid:3}]->(d), (c)-[:R {eid:4}]->(d);"
    ],
    "MATCH (a:N {id:'A'}) RETURN DISTINCT COUNT { MATCH (a)-[:R*1..2]->(y) } AS c;",
    ("value", 4),
    "Four paths of length 1..2 leave A. DISTINCT applies to the outer row, not to what the "
    "subquery counts. Without DISTINCT the same query returns 4.",
)

case(
    5483,
    "COUNT {} without an outer DISTINCT (control, expected to pass)",
    [
        "CREATE (a:N {id:'A'}), (b:N {id:'B'}), (c:N {id:'C'}), (d:N {id:'D'}), "
        "(a)-[:R {eid:1}]->(b), (a)-[:R {eid:2}]->(c), (b)-[:R {eid:3}]->(d), (c)-[:R {eid:4}]->(d);"
    ],
    "MATCH (a:N {id:'A'}) RETURN COUNT { MATCH (a)-[:R*1..2]->(y) } AS c;",
    ("value", 4),
    "Control for the case above.",
)

case(
    5462,
    "a path-dependent BFS filter hides a reachable destination",
    [
        "CREATE (a:N {id:'A'}), (b:N {id:'B'}), (d:N {id:'D'}), "
        "(a)-[:R {tag:'bad'}]->(b), (a)-[:R {tag:'good'}]->(b), (b)-[:R {tag:'bd'}]->(d);"
    ],
    "MATCH (a:N {id:'A'}) MATCH p=(a)-[:R*BFS (r,n,p | size(relationships(p)) = 1 "
    "OR relationships(p)[0].tag = 'good')]->(x) WHERE x.id = 'D' RETURN x.id AS reached;",
    ("rows", 1),
    "A-good->B-bd->D satisfies the filter at every hop, so D is reachable. The same filter under "
    "a plain * expansion does reach D; only *BFS loses it, because B is settled via the 'bad' "
    "edge and the 'good' arrival is discarded before anything extends past B.",
)

case(
    5462,
    "the same filter under a plain star expansion (control, expected to pass)",
    [
        "CREATE (a:N {id:'A'}), (b:N {id:'B'}), (d:N {id:'D'}), "
        "(a)-[:R {tag:'bad'}]->(b), (a)-[:R {tag:'good'}]->(b), (b)-[:R {tag:'bd'}]->(d);"
    ],
    "MATCH (a:N {id:'A'}) MATCH p=(a)-[:R* (r,n,p | size(relationships(p)) = 1 "
    "OR relationships(p)[0].tag = 'good')]->(x) WHERE x.id = 'D' RETURN x.id AS reached;",
    ("rows", 1),
    "Control: exhaustive expansion honours the same filter.",
)

case(
    5485,
    "a reversed BFS plan returns the relationship list backwards",
    [
        "CREATE (a:N {id:'A'})-[:R {eid:1}]->(b:N {id:'B'})-[:R {eid:2}]->(c:Dst {id:'C'});",
        "CREATE INDEX ON :N;",
        "CREATE INDEX ON :Dst;",
    ],
    "MATCH (a:N)-[r:R*BFS]->(b:Dst) WHERE startNode(r[0]) <> a RETURN 1 AS z;",
    ("no_rows",),
    "The first relationship of a path starting at `a` must start at `a`. The A->C row comes back "
    "with edges [2,1]. The indexes are what make the planner choose the reverse direction.",
)

case(
    5438,
    "unbounded *ALLSHORTEST drops an equal-weight path at an intermediate tie",
    [
        "CREATE (s:N {id:'S'}), (a:N {id:'A'}), (b:N {id:'B'}), (t:N {id:'T'}), "
        "(s)-[:R {eid:1, w:4}]->(a), (s)-[:R {eid:2, w:1}]->(b), "
        "(b)-[:R {eid:3, w:3}]->(a), (a)-[:R {eid:4, w:1}]->(t);"
    ],
    "MATCH p=(s:N {id:'S'})-[:R*ALLSHORTEST (r,n | r.w) tw]->(t:N {id:'T'}) RETURN count(*) AS c;",
    ("value", 2),
    "S-A-T and S-B-A-T both total weight 5, so both are shortest. Only [1,4] comes back. The two "
    "routes tie at the intermediate node A but at different hop counts; a tie at the target "
    "returns both paths.",
)

case(
    5400,
    "*ALLSHORTEST reuses one relationship when weights are zero",
    ["CREATE (a:N {id:'A'})-[:R {rid:1}]->(b:N {id:'B'});"],
    "MATCH p=(a:N {id:'A'})-[:R*ALLSHORTEST (r,n | 0)]-(b:N {id:'B'}) "
    "WHERE relationships(p)[0] IN relationships(p)[1..] RETURN 1 AS z;",
    ("no_rows",),
    "A relationship must not repeat within one path. The graph has a single edge, yet a returned "
    "path is A-B-A-B traversing it three times.",
)

case(
    5439,
    "*ALLSHORTEST accepts a final hop never checked with that prefix",
    [
        "CREATE (s:N {id:'S'}), (a:N {id:'A'}), (b:N {id:'B'}), (x:N {id:'X'}), (t:N {id:'T'}), "
        "(s)-[:R {eid:1, w:1}]->(a), (s)-[:R {eid:2, w:1}]->(b), (a)-[:R {eid:3, w:1}]->(x), "
        "(b)-[:R {eid:4, w:1}]->(x), (x)-[:R {eid:5, w:1}]->(t);"
    ],
    "MATCH path=(s:N {id:'S'})-[:R*ALLSHORTEST 3 (r,n | r.w) tw "
    "(r,n,pp | length(pp) < 3 OR nodes(pp)[1].id = 'A')]->(t:N {id:'T'}) "
    "WHERE length(path) = 3 AND nodes(path)[1].id = 'B' RETURN 1 AS z;",
    ("no_rows",),
    "At its own final hop a length-3 path has length(pp)=3, so the filter admits it only when the "
    "second node is A. Every returned length-3 path through B violates the filter at that hop.",
)

case(
    5439,
    "*ALLSHORTEST loses the only path its filter admits",
    [
        "CREATE (s:N {id:'S'}), (a:N {id:'A'}), (b:N {id:'B'}), (x:N {id:'X'}), (t:N {id:'T'}), "
        "(s)-[:R {eid:1, w:1}]->(a), (s)-[:R {eid:2, w:1}]->(b), (a)-[:R {eid:3, w:1}]->(x), "
        "(b)-[:R {eid:4, w:1}]->(x), (x)-[:R {eid:5, w:1}]->(t);"
    ],
    "MATCH path=(s:N {id:'S'})-[:R*ALLSHORTEST 3 (r,n | r.w) tw "
    "(r,n,pp | length(pp) < 3 OR nodes(pp)[1].id = 'B')]->(t:N {id:'T'}) RETURN count(*) AS c;",
    ("value", 1),
    "The same graph as the reported case with the filter mirrored to admit B instead of A. "
    "S-B-X-T satisfies it at every hop, and nothing comes back at all. Which way the defect "
    "shows is decided by which prefix wins the heap, not by the data, so this direction is the "
    "clearer test: a lost path cannot be argued to be a different reading of the filter.",
)

case(
    5463,
    "*WSHORTEST evaluates an orientation-sensitive weight lambda reversed",
    ["CREATE (a {id:'A'}), (c {id:'C'}), " "(a)-[:R {eid:1, a:10, b:1}]->(c), (a)-[:R {eid:2, a:1, b:10}]->(c);"],
    "MATCH (c {id:'C'}) MATCH p=(a {id:'A'})-[:R*WSHORTEST "
    "(r,n | CASE WHEN startNode(r) = n THEN r.a ELSE r.b END) tw]->(c) "
    "WITH relationships(p)[0] AS e, tw WHERE e.b <> tw RETURN 1 AS z;",
    ("no_rows",),
    "Traversed forward A->C, edge 2 costs b=10 and edge 1 costs b=1, so the cheapest path is edge "
    "1 at cost 1. The engine returns edge 2 and reports total weight 1. The leading MATCH on C is "
    "what makes the planner search backwards.",
)

# Found while narrowing the issues above; not itself reported.
case(
    0,
    "the weight lambda is evaluated for the seed vertex, inflating the total",
    ["CREATE (a:N {id:'A'})-[:R {w:7}]->(b:N {id:'B'});"],
    "MATCH p=(a:N {id:'A'})-[:R*WSHORTEST (r,n | 1) tw]->(b:N {id:'B'}) RETURN tw AS t;",
    ("value", 1),
    "One hop, each hop costing 1, so the total is 1. The seed vertex is evaluated once with a "
    "null relationship and its contribution is folded in, giving (hops + 1) times the constant: "
    "2 here, 3 over two hops, and 30 for (r,n | 10) over two hops. A lambda reading a "
    "relationship property escapes only accidentally, since the property of a null relationship "
    "is null and the accumulator returns early. *ALLSHORTEST is affected identically.",
)

# ------------------------------------------------------------- planner / filters

case(
    5484,
    "ORDER BY eliminated above an index scan driven by many rows",
    [
        "CREATE (:L {v:1}), (:L {v:2}), (:L {v:3});",
        "UNWIND range(1,5) AS x CREATE (:M {x:x});",
        "CREATE INDEX ON :M(x);",
    ],
    "MATCH (n:L) WITH n.v AS v ORDER BY v DESC MATCH (m:M) WHERE m.x > 2 "
    "WITH m.x AS x ORDER BY x WITH collect(x) AS xs "
    "WHERE size([i IN range(0, size(xs)-2) WHERE xs[i] > xs[i+1]]) > 0 RETURN 1 AS z;",
    ("no_rows",),
    "A sorted list has no adjacent inversion, so this is unsatisfiable for every graph. The plan "
    "carries no OrderBy {x}: the index scan yields x in order per driving row, which makes three "
    "concatenated sorted runs, not one sorted sequence. Observed xs = [3,4,5,3,4,5,3,4,5].",
)

case(
    5484,
    "ORDER BY eliminated with no label scan involved",
    [
        "UNWIND range(1,5) AS x CREATE (:M {x:x});",
        "CREATE INDEX ON :M(x);",
    ],
    "UNWIND range(1,3) AS k WITH k ORDER BY k MATCH (m:M) WHERE m.x > 2 "
    "WITH m.x AS x ORDER BY x WITH collect(x) AS xs "
    "WHERE size([i IN range(0, size(xs)-2) WHERE xs[i] > xs[i+1]]) > 0 RETURN 1 AS z;",
    ("no_rows",),
    "Smaller than the reported form: no second label and no driving MATCH, just an UNWIND of "
    "three values. The inner ORDER BY is what keeps the elimination alive, because the "
    "disqualifying notification from an unindexed scan only reaches the innermost sort in "
    "progress. Dropping it, or feeding the scan an UNWIND directly, both give the right answer.",
)

case(
    5484,
    "the same query with the inner ORDER BY removed (control, expected to pass)",
    [
        "UNWIND range(1,5) AS x CREATE (:M {x:x});",
        "CREATE INDEX ON :M(x);",
    ],
    "UNWIND range(1,3) AS k MATCH (m:M) WHERE m.x > 2 "
    "WITH m.x AS x ORDER BY x WITH collect(x) AS xs "
    "WHERE size([i IN range(0, size(xs)-2) WHERE xs[i] > xs[i+1]]) > 0 RETURN 1 AS z;",
    ("no_rows",),
    "Control: an UNWIND directly beneath the scan is the one input shape the eliminator checks.",
)

case(
    5377,
    "a predicate over a pattern comprehension's named path is dropped in filter position",
    ["CREATE (:N {id:'a'})-[:R]->(:N {id:'b'});"],
    "MATCH (n:N) WHERE size([p=(n)-[:R]->(m) WHERE length(p) = 2 | m]) > 0 RETURN 1 AS z;",
    ("no_rows",),
    "Every path here has length 1, so the comprehension is empty and its size is 0. In RETURN "
    "position the same expression does evaluate to 0; only in filter position is the inner "
    "predicate lost.",
)

case(
    5377,
    "the same comprehension in RETURN position (control, expected to pass)",
    ["CREATE (:N {id:'a'})-[:R]->(:N {id:'b'});"],
    "MATCH (n:N) WITH size([p=(n)-[:R]->(m) WHERE length(p) = 2 | m]) AS sz " "WHERE sz <> 0 RETURN 1 AS z;",
    ("no_rows",),
    "Control for the case above.",
)

case(
    4545,
    "MERGE with a pattern-comprehension property hits a planner invariant",
    [],
    "MERGE (n{k:([()<-[r0]-()|1] <= [1])}) RETURN 1 AS z;",
    ("ok",),
    "The query is well formed. It must either run or fail with an ordinary type error, not with "
    "the engine's own 'should not happen' message. The same comparison outside MERGE evaluates.",
)

case(
    4545,
    "the same planner invariant without MERGE and without a comparison",
    [],
    "MATCH (n {k:[(a)--()|1]}) RETURN 1 AS z;",
    ("ok",),
    "Much smaller than the reported form, and it shows what the trigger really is: neither MERGE "
    "nor the list comparison is needed. What matters is a user-declared variable in a pattern "
    "comprehension inside a pattern's property map. An edge property map fails the same way, the "
    "all-anonymous [()--()|1] succeeds, and the same comparison in a WHERE succeeds.",
)

case(
    4545,
    "all-anonymous comprehension in a property map (control, expected to pass)",
    [],
    "MATCH (n {k:[()--()|1]}) RETURN 1 AS z;",
    ("ok",),
    "Control: with nothing user-declared in the comprehension's pattern, no symbol is "
    "misattributed to the property filter and planning succeeds. This is the contrast that "
    "localises the defect to the identifier, not to the comprehension.",
)

# ------------------------------------------------------------------- scans

case(
    5399,
    "an undirected self-loop is yielded twice by an edge-type index scan",
    [
        "CREATE (a:N {id:'A'});",
        "MATCH (a:N {id:'A'}) CREATE (a)-[:R {eid:1}]->(a);",
        "CREATE EDGE INDEX ON :R;",
    ],
    "MATCH (x)-[s:R]-(y) WHERE x = y WITH s, count(*) AS c WHERE c <> 1 RETURN 1 AS z;",
    ("no_rows",),
    "A self-loop has one distinct endpoint binding, so an undirected pattern must yield it once. "
    "The indexed plan (ScanAllByEdgeType) yields it twice; without the edge index the plan uses "
    "Expand and agrees with that.",
)

# ------------------------------------------------------------------- MERGE

case(
    4547,
    "MERGE emits one row per match, not per input row (settled semantics, expected to pass)",
    ["CREATE (:S);"],
    "UNWIND [1,2,1] AS k MATCH (s:S) MERGE (x)<-[a:A {k:k}]-(s)-[b:B]->(y) RETURN count(*) AS c;",
    ("value", 4),
    "The reported premise, that MERGE must emit exactly one row per input row, does not hold. "
    "MERGE emits one row per match of its pattern, as a plain MATCH of the same pattern does. "
    "Row k=1 creates a B edge, row k=2 creates a second, and the repeated k=1 row then matches "
    "both and emits two rows. This case pins the correct behaviour so that clamping MERGE to its "
    "input cardinality would show up as a regression.",
)

case(
    4547,
    "MERGE multiplies rows with no writes at all (control, expected to pass)",
    ["CREATE (s:S), (x:X), (y1:Y), (y2:Y), " "(s)-[:A {k:1}]->(x), (s)-[:B]->(y1), (s)-[:B]->(y2);"],
    "UNWIND [1] AS k MATCH (s:S) MERGE (x)<-[a:A {k:k}]-(s)-[b:B]->(y) RETURN count(*) AS c;",
    ("value", 2),
    "Both B edges pre-exist, so this statement writes nothing, and one input row still gives two "
    "output rows. That is what rules out a cardinality defect: the row multiplication does not "
    "depend on any same-statement write.",
)

# ------------------------------------------------------- expressions and crashes

case(
    4755,
    "INT64_MIN / -1 raises SIGFPE and kills the server",
    [],
    "RETURN (-9223372036854775807 - 1) / -1 AS o;",
    ("error", "overflow"),
    "The quotient is not representable, so the hardware traps. Dividing the same value by 1 "
    "works. An out-of-range result must be an ordinary query error.",
)

case(
    4755,
    "INT64_MIN % -1 raises SIGFPE (variant not in the report)",
    [],
    "RETURN (-9223372036854775807 - 1) % -1 AS o;",
    ("error", "overflow"),
    "Same trap through the modulo operator. Both operators guard a zero right-hand side one line "
    "above and neither guards this case.",
)

case(
    4756,
    "deeply nested parentheses overflow the stack",
    [],
    "__NEST__4000",
    ("error", "nest"),
    "Must be a clean depth-limit error, not SIGSEGV. 1500 levels succeed and 4000 crash. The "
    "overflow is in the AST-building visitor, which spends about twenty frames per nesting level "
    "walking the expression precedence chain.",
)

case(
    4738,
    "datetime + duration wraps the year instead of rejecting it",
    [],
    'RETURN (datetime("9999-12-31T00:00:00Z") + duration("P20284000D")).year AS y;',
    ("error", "year"),
    "Construction validates the year to 0..9999, so arithmetic leaving that range must be "
    "rejected too. Returns -1. Other observed wraps: P20280000D gives -12, and "
    'datetime("0000-01-01T00:00:00Z") - duration("P366D") gives -2.',
)

case(
    4757,
    "two result columns with the same generated name are rejected",
    [],
    "RETURN round(2.5), round(3.5);",
    ("ok",),
    "Two distinct expressions collapse to one generated column name because the name is taken "
    "from the stripped query text, where both literals have become the same placeholder. The "
    "error names the column 'round(0.0)'. Neo4j and FalkorDB run all these.",
)

case(
    4757,
    "same defect through STARTS WITH",
    [],
    "RETURN 'abc' STARTS WITH '', '' STARTS WITH '';",
    ("ok",),
    'Reported column name is \'"a"STARTSWITH"a"\'.',
)

case(
    4757,
    "same defect through modulo",
    [],
    "RETURN -1 % 3, 1 % -3, -5 % 2;",
    ("ok",),
    "Reported column name is '-0%0'.",
)

# -------------------------------------------------------------- input validation

case(
    4736,
    "LOAD CSV with a non-string parameter gives no type error",
    [],
    "LOAD CSV FROM $p WITH HEADER AS row RETURN row;",
    ("error", "string"),
    "The literal form rejects a non-string with 'CSV file path should be a string literal'. The "
    "parameter form evaluates to a disengaged optional and then dereferences it, which is "
    "undefined behaviour: the path is whatever the uninitialised bytes hold, and on this build "
    "they read as empty, giving 'CSV file not found: '. The enormous allocation originally "
    "reported was that same read landing on a large string length, so the defect is masked "
    "rather than fixed.",
    params={"p": None},
)

case(
    4737,
    "REGISTER REPLICA wraps an out-of-range port",
    [],
    'REGISTER REPLICA rneg ASYNC TO "127.0.0.1:-1";',
    ("error", "socket address"),
    "Must be rejected as an invalid socket address. The port is narrowed to uint16 before it is "
    "validated, so -1 becomes 65535, 70000 becomes 4464 and 65536 becomes 0. The registration "
    "reports an error yet leaves a persisted, retrying entry that SHOW REPLICAS lists.",
)
