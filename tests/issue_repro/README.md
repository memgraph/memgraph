# Reproduction triage for a batch of reported open issues

21 open issues, reported against 3.12.0-3.14.0, retested against master
(`1502b809de`, v3.15.0+16) built RelWithDebInfo with
`--storage-properties-on-edges`.

**20 of 21 reproduce. 1 reproduces only in part.** Nothing here was found to be
already fixed outright.

Run the suite:

```bash
tests/ve3/bin/python3 tests/issue_repro/run.py --binary build/memgraph
# or one issue at a time
tests/ve3/bin/python3 tests/issue_repro/run.py --binary build/memgraph --issue 5489
```

Each case asserts the *correct* behaviour, so a case that fails is a defect
still present and a case that passes has been fixed. Four cases are controls: a
near-identical query that already behaves correctly, which is what localises
most of these defects. Current state: 22 fail, 4 pass (the controls).

One server per case, fresh data directory, durability off, so the two cases that
kill the server cannot affect any other result.

## What reproduces

| Issue | Defect | Root cause | Confidence |
| --- | --- | --- | --- |
| 5489 | Pruning BFS admits a closing hop the node filter rejects | `operator.cpp` `try_visit` | confirmed |
| 5483 | Outer `DISTINCT` changes what `COUNT {}` counts | `rewrite/pruning_bfs.cpp:281` | confirmed |
| 5462 | Path-dependent BFS filter hides a reachable destination | first-arrival pruning vs path filter | mechanism confirmed, line not pinned |
| 5485 | Reversed BFS plan returns the relationship list backwards | not pinned | reproduced only |
| 5438 | Unbounded `*ALLSHORTEST` drops an equal-weight path at an intermediate tie | not pinned | reproduced only |
| 5400 | `*ALLSHORTEST` reuses one relationship under zero weights | not pinned | reproduced only |
| 5439 | `*ALLSHORTEST` accepts a final hop never checked with that prefix | not pinned | reproduced only |
| 5463 | `*WSHORTEST` evaluates an orientation-sensitive weight lambda reversed | not pinned | reproduced only |
| 5484 | `ORDER BY` eliminated above an index scan driven by many rows | not pinned | reproduced only |
| 5377 | Named-path predicate in a pattern comprehension dropped in filter position | not pinned | reproduced only |
| 4545 | `MERGE` with a pattern-comprehension property hits a planner invariant | `rule_based_planner.hpp:173` `ThrowPlannerBug` | throw site found |
| 5399 | Undirected self-loop yielded twice by an edge-type index scan | not pinned | reproduced only |
| 4547 | `MERGE` emits more rows than its input | `MergeCursor` match branch cardinality | mechanism confirmed, line not pinned |
| 4755 | `INT64_MIN / -1` kills the server (SIGFPE) | `typed_value.cpp:1897`, `:1922` | confirmed, backtrace |
| 4756 | Deeply nested parentheses kill the server (SIGSEGV) | `cypher_main_visitor.cpp:5305` | confirmed, backtrace |
| 4738 | `datetime ± duration` wraps the year | not pinned | reproduced only |
| 4757 | Duplicate generated column names rejected | name taken from stripped query text | mechanism evident from the message |
| 4737 | `REGISTER REPLICA` wraps an out-of-range port | `io/network/endpoint.cpp:163`, `:182` | confirmed |
| 4551 | pymgclient holds the GIL across blocking I/O | no `Py_BEGIN_ALLOW_THREADS` anywhere | confirmed |
| 4462 | pymgclient aborts fetching a point | `glue.c:527`, `connection-int.c:189` | confirmed |

## Partially reproducing

**4736 — LOAD CSV with a non-string parameter.** The reported symptom, an
enormous garbage allocation (112 TiB) stopped only by the memory limiter, does
not happen on master. What remains is a missing type check: every non-string
parameter type (null, int, bool, float, list, map) is silently dropped to an
empty path and reported as `CSV file not found: `. The literal form is checked
properly and says `CSV file path should be a string literal`.

`ToOptionalString` (`src/query/plan/operator.cpp:9940`) returns `std::nullopt`
for anything that is not a string rather than raising, so the non-string value
is no longer reinterpreted as a length-prefixed string. That is why the huge
allocation is gone. The remaining defect is the missing type error and the
misleading message.

## Not in this repository

4551 and 4462 are `memgraph/pymgclient`, not `memgraph/memgraph`. Both were
reported as Windows-only; both reproduce on Linux, so neither is
platform-specific. They are not part of the suite, which drives the server over
Bolt. Reproduce them with the scripts in the issues.

## Root causes established

### 4755 — INT64_MIN / -1 and INT64_MIN % -1 (SIGFPE)

`operator/` (`src/query/typed_value.cpp:1897`) and `operator%` (`:1922`) each
guard a zero right-hand side on the line above and neither guards the one
quotient that is not representable:

```cpp
if (b.ValueInt() == 0LL) throw TypedValueException("Division by zero");
return TypedValue(a.ValueInt() / b.ValueInt(), a.alloc_);
```

Backtrace confirms `memgraph::query::operator/` at that line, reached from
`ExpressionEvaluator::Visit` (`eval.hpp:417`), signal 8. The modulo variant at
`:1922` via `eval.hpp:418` crashes identically and is **not mentioned in the
issue**; both need the same guard.

### 4756 — deep nesting (SIGSEGV)

Stack overflow while **building the AST**, not in the parser and not in the
evaluator. The faulting frame is `__dynamic_cast` called from
`CypherMainVisitor::ExtractOperators`
(`src/query/frontend/ast/cypher_main_visitor.cpp:5305`).

Each nesting level costs roughly twenty C++ frames, because every level walks
the whole expression precedence chain:
`visitExpression12 → ... → visitExpression3 → visitExpression2a → visitExpression2b → visitAtom → visitParenthesizedExpression → visitExpression → ...`

1500 levels succeed, 4000 overflow. No depth limit exists in the frontend, so
the depth a query may reach is whatever the thread stack happens to allow.

### 5483 — an outer DISTINCT changes what COUNT {} counts

`VisitSubquery` (`src/query/plan/rewrite/pruning_bfs.cpp:281`) saves and
restores `deduplicates_` around a subquery, but never resets it before
descending:

```cpp
void VisitSubquery(LogicalOperator &branch) {
  auto saved_dedup = deduplicates_;
  auto saved_stack = dedup_stack_;
  branch.Accept(*this);
```

`PreVisit(Distinct &)` (line 72) sets `deduplicates_ = true`. The walk then
reaches `PreVisit(RollUpApply &)` (line 195), which visits the `COUNT {}`
branch with that flag still true. Inside the branch the guard at line 232
(`if (!deduplicates_ || rewrite_blocked_) return true;`) therefore does not
bail, and line 240 converts the expansion:

```cpp
op.type_ = EdgeAtom::Type::PRUNING_BFS;
```

Pruning BFS yields each endpoint once, so the count becomes the endpoint-set
size 3 instead of the path count 4. An outer `DISTINCT` says nothing about the
multiplicity a subquery counts: the branch's rows are collected by the
`RollUpApply`, never deduplicated by the outer `Distinct`.

### 5489 — pruning BFS admits a closing hop the filter rejects

A different defect from 5483, in the cursor rather than the rewrite. Both are
only reachable because `DISTINCT` enables the substitution; here the
substitution is legitimate and the cursor computes a wrong endpoint set.

In `PruningBFSCursor::expand_from_vertex`'s `try_visit`
(`src/query/plan/operator.cpp`, around 3205-3235) the filter lambda is
evaluated with the inner node bound to `next_vertex`, and then:

```cpp
if (already_seen) {
  source_decided_ = true;
  source_pending_ = true;
  return;
}
```

On the graph `A-[1]->B`, `B-[2]->A` with `(a)-[:R*1..2 (r,n | n <> a)]-(b)`:
expanding A's out-edges visits B and marks it; expanding A's in-edges reaches B
again over edge 2, `MaySettleSource` computes a closed walk of length 2 which
is in bounds, the filter is evaluated with `n = B` and passes, and the source A
is then declared settled and emitted.

The hop being admitted is the one that closes the walk back to **A**, but the
filter is never evaluated with `n` bound to A, so `n <> a` cannot reject it.
Checking only the arrival at `next_vertex` is not enough: the vertices on the
closing portion of the walk, the source included, go unchecked.

### 4737 — REGISTER REPLICA wraps an out-of-range port

Two defects, the first structural. In
`Endpoint::ParseAndCreateSocketOrAddress` (`src/io/network/endpoint.cpp:153`)
the port is narrowed inside the lambda that produces it, at line 163:

```cpp
return static_cast<uint16_t>(utils::ParseInt(parts[1]));
```

and only then validated, at line 168. `ValidatePort` takes
`std::optional<uint16_t>` (line 182), so **both of its range checks are dead
code by construction**: `port < 0` (line 187) cannot hold for an unsigned type,
and `port > std::numeric_limits<uint16_t>::max()` (line 193) cannot hold for a
value of that type. The information the function exists to check has already
been destroyed by its own parameter type. Measured: `-1` becomes 65535, `70000`
becomes 4464, `65536` becomes 0, and all three validate.

Second defect: registration reports `Couldn't register replica rneg. Error: 5`
yet `SHOW REPLICAS` then lists the entry with the wrapped address and status
`invalid`, and it keeps retrying. The ordering of "persist the entry" against
"validate and connect" in the registration path was not pinned down.

Note the sibling path is correct: `SET REPLICATION ROLE TO REPLICA`
(`src/query/interpreter.cpp:445`) calls `ValidatePort(port)` on the
**un-narrowed** `int64_t` before casting at line 448. Only the
`REGISTER REPLICA` path narrows first.

### 4547 — MERGE emits more rows than its input

Minimal case, two lines instead of the ten-node original:

```cypher
CREATE (:S);
UNWIND [1,2,1] AS k MATCH (s:S) MERGE (x)<-[a:A {k:k}]-(s)-[b:B]->(y) RETURN count(*);
```

Three input rows give four output rows. The plan's match branch is

```
* Merge
|\ On Match
| * EdgeUniquenessFilter {a : b}
| * Expand (s)-[b:B]->(y)
| * Filter {a.k}
| * Expand (s)-[a:A]->(x)
```

Row `k=1` creates an `A{k:1}` and a `B` edge; row `k=2` creates `A{k:2}` and a
second `B` edge; the repeated `k=1` row then matches `A{k:1}` against **both**
`B` edges and emits two rows for one input row. The match branch is pulled to
exhaustion per input row instead of being held to one row.

The excess needs a duplicate **separated by an intervening distinct row**,
which the issue does not report:

| input | output | correct |
| --- | --- | --- |
| `[1,2,1]` | 4 | 3 |
| `[1,1,2]` | 3 | 3 |
| `[1,2]` | 2 | 2 |
| `[1,2,3]` | 3 | 3 |

Both engines create two `B` edges, so the divergence from Neo4j is purely the
row count, not the write visibility.

### 5462 — a path-dependent BFS filter hides a reachable destination

Minimal case, three nodes:

```cypher
CREATE (a:N {id:'A'}), (b:N {id:'B'}), (d:N {id:'D'}),
       (a)-[:R {tag:'bad'}]->(b), (a)-[:R {tag:'good'}]->(b), (b)-[:R {tag:'bd'}]->(d);
```

With the filter `(r,n,p | size(relationships(p)) = 1 OR relationships(p)[0].tag = 'good')`:

- `*BFS` returns only `(B, ['bad'])`. D is unreachable and even the valid
  `['good']` arrival at B is missing.
- a plain `*` expansion with the same filter returns all three correct answers,
  including `(D, ['good','bd'])`.

B is settled on first arrival, over the `bad` edge; the `good` arrival at B is
discarded as already-visited; extending the `bad` prefix to D fails the filter,
and no other prefix to B is ever explored. A filter whose value depends on the
path prefix rather than only on `(r, n)` makes first-arrival pruning unsound,
because which prefix a vertex is settled with decides what can be reached
through it. The exact line where the visited set is updated relative to the
filter evaluation was not pinned down.

### 4757 — duplicate generated column names

The generated column name is derived from the **stripped** query text, after
literals have been replaced by placeholders, so two distinct expressions
collapse to one name and the duplicate-name check then rejects the query. The
error messages show the stripped form directly: `round(0.0)` for
`round(2.5), round(3.5)`, `"a"STARTSWITH"a"`, and `-0%0`. Neo4j and FalkorDB
run all three. Whether the right fix is to name columns from the original text
or to stop applying the duplicate check to generated names was not settled.

### 4462 — pymgclient aborts fetching a point

Two defects, and the second is the serious one.

mgclient's own header defines the types (`mgclient.h:172-173`):

```c
MG_VALUE_TYPE_POINT_2D,
MG_VALUE_TYPE_POINT_3D,
```

but pymgclient's `mg_value_to_py_object` (`src/glue.c:527`) has no case for
either, so a point falls to `default:`, sets `RuntimeError` and returns NULL.

`connection_fetch` then takes its NULL branch and calls
`connection_discard_all`, whose first line is

```c
assert(conn->status == CONN_STATUS_EXECUTING);
```

(`src/connection-int.c:189`). During record fetch the status is
`CONN_STATUS_FETCHING`, set at `connection-int.c:137`. So the error path cannot
run without aborting: **any** conversion failure kills the process, and points
are merely the reachable trigger. Not Windows-specific; it shows wherever
assertions are compiled in.

### 4551 — pymgclient holds the GIL across blocking I/O

`Py_BEGIN_ALLOW_THREADS` appears **zero** times in pymgclient's C sources
(`column.c`, `connection.c`, `connection-int.c`, `cursor.c`,
`mgclientmodule.c`, `glue.c`, `router.c`, `types.c`), so every blocking socket
operation holds the GIL: connect, run, pull and fetch alike. Confirmed on Linux
by a blocked connect freezing the whole interpreter, including the main
thread's own `time.sleep`.

## Clusters worth fixing together

- **5489 and 5483** are both reachable only because `DISTINCT` authorises the
  pruning-BFS substitution, but they are *two* defects: 5483 is the rewrite
  authorising the substitution inside a `COUNT {}` subquery, 5489 is the cursor
  returning a wrong endpoint set once substituted. Fixing the rewrite will hide
  5489's symptom in the `COUNT {}` shape while leaving the cursor wrong.
- **5438, 5439, 5400** are all `*ALLSHORTEST` bookkeeping: an equal-weight
  arrival dropped, a filter checked against a different prefix than the one
  emitted, and missing edge uniqueness. Worth reading the cursor once for all
  three.
- **5462 and 5489** are both "pruning changed the answer, not just the
  multiplicity".
- **4755's two operators** need one guard each, in adjacent functions.
- **4757, 4738, 4736, 4737** are all missing or ineffective input validation.

## Method notes

- Most probes assert a property true of every graph, so any returned row is a
  counterexample. That keeps them independent of row order and plan choice.
- The crash cases are judged on the server's captured exit signal, not on the
  client's connection error: a dropped connection alone does not distinguish a
  crash from a timeout.
- `--storage-properties-on-edges` is required; most of these setups put
  properties on edges and silently fail to build the graph without it.
- 4756 was tested on RelWithDebInfo. A Debug build has larger frames and would
  overflow sooner, so the depth threshold is build-specific; the absence of any
  limit is not.
