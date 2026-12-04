# Reproduction triage for a batch of reported open issues

21 open issues, reported against 3.12.0-3.14.0, retested against master
(`1502b809de`, v3.15.0+16) built RelWithDebInfo with
`--storage-properties-on-edges`.

**20 of the 21 reproduce as defects.** The 21st, 4547, reproduces the reported
numbers but its premise does not hold, so it is not a defect; the suite keeps
it as a control that pins the correct behaviour. Nothing here was found
already fixed, and one issue (4736) turned out more serious than reported
rather than less.

Run the suite:

```bash
tests/ve3/bin/python3 tests/issue_repro/run.py --binary build/memgraph
# or one issue at a time
tests/ve3/bin/python3 tests/issue_repro/run.py --binary build/memgraph --issue 5489
```

Each case asserts the *correct* behaviour, so a case that fails is a defect
still present and a case that passes has been fixed. Six cases are controls: a
near-identical query that already behaves correctly, which is what localises
most of these defects.

One server per case, fresh data directory, durability off, so the two cases
that kill the server cannot affect any other result.

## What reproduces

| Issue | Defect | Root cause |
| --- | --- | --- |
| 5489 | Pruning BFS admits a closed walk whose far branch was filtered in the other direction | `operator.cpp:3184` `ClosedWalkLength` |
| 5483 | Outer `DISTINCT` carried into a `RollUpApply` branch | `rewrite/pruning_bfs.cpp:195`, `:281` |
| 5462 | BFS latches a vertex on first accepted arrival under a prefix-dependent filter | `operator.cpp:2822`, `:2860` |
| 5485 | `STShortestPathCursor` never consults `is_reverse_` | `operator.cpp:2580-2600` |
| 5438 | `*ALLSHORTEST` memo key drops depth when unbounded, successor map keeps it | `operator.cpp:3749-3751` |
| 5400 | `*ALLSHORTEST` enforces no relationship uniqueness at all | `operator.cpp:3794`, `:4023` |
| 5439 | `*ALLSHORTEST` filters one representative prefix per memo state | `operator.cpp:3765-3788` |
| 5463 | `can_flip` inspects the filter lambda and never the weight lambda | `variable_start_planner.cpp:84-98` |
| 5484 | `ORDER BY` eliminated above an index scan driven by many rows | `order_by_elimination.hpp:226`, `:139` |
| 5377 | Pattern-comprehension filter in filter position gets no named path and no guard | `rule_based_planner.hpp:1891`, `:1899` |
| 4545 | Collector admits the comprehension's own pattern variable into a property filter | `preprocess.hpp:94-98` |
| 5399 | Edge-index scans emit every undirected edge twice, self-loops included | `operator.cpp:1270-1278` |
| 4755 | No `INT64_MIN / -1` guard in division or modulo | `typed_value.cpp:1897`, `:1922` |
| 4756 | No expression-depth limit; AST visitor overflows the stack | `cypher_main_visitor.cpp:5305` |
| 4738 | Datetime arithmetic bypasses the year-range validation | not pinned |
| 4757 | Column name generated from the stripped query text | not pinned |
| 4737 | Port narrowed before validation; failed registration not rolled back | `endpoint.cpp:162`, `replication_handler.hpp:303-325` |
| 4736 | Disengaged `std::optional` dereferenced for the CSV path | `operator.cpp:9940`, `:10066`, `:10073` |
| 4551 | pymgclient holds the GIL across blocking I/O | no `Py_BEGIN_ALLOW_THREADS` anywhere |
| 4462 | pymgclient has no point case, and its error path asserts the wrong status | `glue.c:527`, `connection-int.c:189` |

## Cross-checked against Neo4j

Run against Neo4j 2026.06.0 community on the same data, for the cases whose
syntax exists in both engines.

| Case | Memgraph | Neo4j | |
| --- | --- | --- | --- |
| 5484 unsorted collect | `[3,4,5,3,4,5,3,4,5]` | `[3,3,3,4,4,4,5,5,5]` | differ |
| 5483 `DISTINCT COUNT {}` | 3 | 4 | differ |
| 5483 plain `COUNT {}` | 4 | 4 | agree |
| 5377 named-path predicate in `WHERE` | 1 row | 0 rows | differ |
| 5377 same in `RETURN` | 0, 0 | 0, 0 | agree |
| 4545 simplified `MATCH` form | planner error | plans, no rows | differ |
| 4757 `round(2.5), round(3.5)` | rejected | `3.0, 4.0` | differ |
| 4738 datetime overflow | `-1` | `65535` | differ |
| 4755 `INT64_MIN / -1` | SIGFPE | `-9223372036854775808` | differ |
| 4755 `INT64_MIN % -1` | SIGFPE | `0` | differ |
| 5399 undirected self-loop, no edge index | once | once | agree |

Two results are worth keeping in mind. Neo4j does not reject an out-of-range
year either; it returns the arithmetically correct 65535 where Memgraph wraps to
-1, so 4738 is about the wrapping rather than about the missing validation.
And Neo4j wraps `INT64_MIN / -1` to `INT64_MIN` rather than erroring, so a
wrapping result is defensible for 4755; crashing is not.

**Not cross-checkable.** 5489, 5462, 5439, 5463, 5438, 5400 and 5485 all use
`*BFS`, `*WSHORTEST` or `*ALLSHORTEST` with inline filter and weight lambdas,
which has no Neo4j equivalent. Rewriting them into plain Cypher would decide the
expected answer by assumption, so for these the oracle is that **Memgraph
contradicts itself**: the same query with `DISTINCT` removed, or under a plain
`*` expansion, or with one endpoint bound instead of the other, answers
correctly. Each such case in the suite is paired with that control.

The 5399 row only establishes the expected answer, since Neo4j has no edge-type
index to compare against; the deviation is Memgraph's indexed plan, which
returns the self-loop twice.

## Which cases differ from the reported ones

Most reproductions are the reported query, because it was already small. These
are the ones where narrowing found something the report did not have.

| Issue | What the narrowed case adds |
| --- | --- |
| 4547 | 1 node and 2 lines, against 10 nodes and a 6-hop pattern. This is what **disproved** the issue. |
| 4545 | Neither MERGE nor the list comparison is needed: `MATCH (n {k:[(a)--()\|1]}) RETURN 1` fails. The trigger is a user-declared variable in a comprehension inside a pattern's property map. |
| 5462 | 3 nodes with parallel `good`/`bad` edges, no `COUNT {}` and no 3-hop prefix. Both prefixes to B are the **same length**, so no shortest-path reading excuses it. |
| 5483 | One clause: `RETURN DISTINCT COUNT { ... }`, against a four-stage `outer_c`/`inner_c` pipeline. |
| 5489 | One driving row and no `WHERE`. Separately, a filter that rejects the walk **only at interior nodes** still emits the source, so the issue title understates the defect. |
| 5484 | No second label and no driving `MATCH`, just `UNWIND range(1,3)`. Shows the inner `ORDER BY` is load-bearing, which the report does not mention. |
| 5439 | The filter mirrored to admit B **loses the only admissible path** and returns nothing. A missing path is a cleaner failure than an extra one. |
| 5463 | Drops the `reduce()` double-computation. Two nodes and one edge suffice, where binding the destination first gives 101 and binding the source first gives 200 on the same graph and pattern. |
| 4755 | `INT64_MIN % -1` crashes identically; the issue reports only division. |
| 4736 | Valgrind under a null parameter, with a string path as the control on the same binary, which is what shows the defect is masked rather than fixed. |
| 4756 | Bisected: 1500 levels succeed, 4000 crash, and the overflow is in the AST visitor rather than the parser. |
| 5399 | Every edge-index scan operator is affected, not only the edge-type one in the report. |
| 4737 | The missing rollback is not port-specific: a legal but unreachable port also leaves a persisted entry. |
| 5483 | `COLLECT {}` and plain pattern comprehensions are affected too, not only `COUNT {}`. |
| new | The weight lambda is evaluated for the seed vertex, so a lambda ignoring `r` returns one hop's cost too many. In none of the reported issues. |

The 5463 two-node pair is documented rather than asserted in the suite: both of
its arms are inflated by the seed-vertex defect above, so the useful claim is
that the two forms must agree with each other, not that either equals a
particular number.

Reproduced with the reported query essentially unchanged, because it was
already minimal: 5485, 5400, 5377, 5438, 4757, 4738, 4551, 4462.

## Not a defect: 4547

The reported numbers reproduce (3 input rows, 4 output rows, 2 `rt6` edges),
but the premise, "MERGE must emit exactly one row per input row", is false.
MERGE emits one row per *match* of its pattern.

Measured here with both `B` edges made to pre-exist, so the statement writes
nothing at all:

| input rows | output rows | statement wrote |
| --- | --- | --- |
| 1 | 2 | no |
| 2 | 4 | no |
| 3 | 6 | no |

A plain `MATCH` of the same pattern likewise returns 2. The row multiplication
does not depend on any same-statement write, so it is not a cardinality defect,
and clamping `MergeCursor` to its input cardinality would break conforming
queries.

A separate comparison against Neo4j 2026.06.0 found that the original repro's
divergence comes from the `OPTIONAL MATCH` row order, which is unspecified and
differs between the engines: with `ORDER BY n3.id` both return 3, with `DESC`
both return 4. That half was not re-run here.

The suite keeps two 4547 cases as passing controls, so that a future change
clamping MERGE's cardinality would show up as a regression.

## More serious than reported: 4736

The issue describes an enormous garbage allocation (112 TiB) caught by the
memory limiter. On master the visible symptom is only
`CSV file not found: ` with an empty path. That is **masking, not a fix.**

`ToOptionalString` (`src/query/plan/operator.cpp:9940`) returns
`std::nullopt` for anything that is not a string, and `MakeReader` then
dereferences it unconditionally, twice:

```cpp
auto maybe_file = ToOptionalString(&evaluator, self_->file_);   // nullopt
...
if (s3_matcher(*maybe_file)) {                                   // :10066
...
// No need to check if maybe_file is std::nullopt, as the parser makes sure
// we can't get a nullptr for the 'file_' member in the LoadCsv clause.
    csv::CsvSource::Create(std::string{*maybe_file}, ...),       // :10073
```

The comment conflates "`file_` is not a null `Expression*`" with "`file_`
evaluates to a string". Dereferencing a disengaged optional is undefined
behaviour, and the path is whatever the uninitialised bytes hold. Valgrind
confirms, with the string path as a control on the same binary: uninitialised
value reports in `MakeReader` frames including `:10073` for a null parameter,
and none at all for `$p="/nonexistent.csv"`.

The original 112 TiB is that read landing on a large string length, which also
explains the issue's note that the size varied between sessions. This build
happens to read zeros. The correct in-tree pattern is two operators away:
`LoadParquetCursor` and `LoadJsonlCursor` use `ValueString()`, which throws on
a type mismatch.

## Not in this repository

4551 and 4462 are `memgraph/pymgclient`. Both were reported as Windows-only;
both reproduce on Linux, so neither is platform-specific. They are not part of
the suite, which drives the server over Bolt.

## Root causes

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
reaches `PreVisit(RollUpApply &)` (line 195), which visits the branch with that
flag still true, so the guard at line 232 does not bail and line 240 converts
the expansion to `PRUNING_BFS`. A `RollUpApply` turns its branch's row *count*
into a list value, so the branch's multiplicity is observable there whatever
the outer pipeline deduplicates; the flag must enter that branch false.

Broader than `COUNT {}`: `COLLECT {}` and plain pattern comprehensions are
affected too, all showing `PruningBFSExpand` in the branch. `EXISTS {}` is not,
since it plans as `EvaluatePatternFilter` where only existence is observable.

The same plan contains its own control: the main pipeline's expansion stays
depth-first, because the non-distinct `Aggregate` below it clears the flag.

### 5489 — pruning BFS admits a walk filtered in the wrong direction

A different defect from 5483, in the cursor rather than the rewrite. Here the
rewrite is legitimately licensed: it reproduces with a single input row and no
`RollUpApply` in the plan at all, and it emits a row no amount of
deduplication removes.

In `PruningBFSCursor::ClosedWalkLength` (`src/query/plan/operator.cpp:3184`),
with direction `BOTH`, two branches meeting is treated as closing a walk
through the source and the length is computed arithmetically:

```cpp
if (branch == seen.first_edge) return std::nullopt;
return current_depth_ + seen.depth + 1;
```

The only filter evaluation is for the hop actually being taken, bound to the
meeting vertex. The remaining `seen.depth` hops are the far branch traversed
*backwards*, and those hops were filtered when the branch was built
*forwards*: each was evaluated with the node away from the source, while the
admitted walk arrives at the node toward it. Those arrivals, the one at the
source included, never reach the lambda. `r` is likewise never bound to the far
branch's edges, so an edge predicate is skipped for the same hops.

The issue title understates this. It is not only the closing hop: a filter that
touches no arrival at the source and rejects the walk purely at interior nodes
still lets the source be emitted. The sibling cases are correct, which
localises it: a directed expansion never reaches this path, and an edge
straight back to the source does bind the source as the arrival.

### 5462 — BFS latches a vertex on its first accepted arrival

In `SingleSourceShortestPathCursor::Pull` (`src/query/plan/operator.cpp:2822`,
`:2860`) `processed_` is both the visited set and the parent-pointer map, keyed
on the vertex alone. The order is: visited test, extend the accumulated path,
evaluate the filter, then enqueue and latch. A *rejected* arrival does not
latch, so a vertex can be retried from another prefix; the defect is that the
first *accepted* arrival latches, and with the three-argument lambda
`(r, n, p | ...)` whether a continuation is admissible depends on that latched
prefix.

Minimal case, three nodes, with both candidate prefixes to B the **same
length**, so no shortest-path reading excuses it:

```cypher
CREATE (a:N {id:'A'}), (b:N {id:'B'}), (d:N {id:'D'}),
       (a)-[:R {tag:'bad'}]->(b), (a)-[:R {tag:'good'}]->(b), (b)-[:R {tag:'bd'}]->(d);
```

B is settled over the `bad` edge; the `good` arrival is discarded at the
visited test before the filter is consulted; extending `bad` to D fails the
filter; D is never reached. A plain `*` expansion with the same filter returns
all three correct answers. The `size(relationships(p)) = 1` clause is
load-bearing: it is what makes the `bad` arrival accepted, hence latching.

First-arrival pruning is sound only when the predicate is memoryless in
`(r, n)`. With `p` the reachable state is (vertex × prefix), so the visited set
is keyed on a projection that does not determine admissibility.

### 5485 — reversed BFS returns the relationship list backwards

`ExpandVariable::is_reverse_` means "the edge list on the frame runs
`node_symbol → input_symbol`". Every other variable-expansion cursor honours
it: `ExpandVariableCursor` (`operator.cpp:2395`, `:2433`),
`SingleSourceShortestPathCursor` (`:2978`),
`ExpandWeightedShortestPathCursor` (`:3631`) and
`ExpandAllShortestPathsCursor` (`:3866`, `:3887`).

`STShortestPathCursor::ReconstructPath` (`operator.cpp:2580-2600`) never reads
it. It walks `in_edge` back from the midpoint, reverses that half, then walks
`out_edge` forward, producing source → sink order unconditionally. The missing
step is a conditional reverse when `self_.is_reverse_`.

The named path is corrupted downstream as a consequence:
`nodes(p)` comes back `['A','B','A']`, a path that revisits a vertex and does
not end at `b`. The control that isolates it: the same flipped plan with a
non-BFS `*1..5` expansion gets the order right, and pinning the start node
un-flips the plan and makes the BFS correct too.

### 5438, 5439, 5400 — one seam in ExpandAllShortestPathsCursor

The cursor runs in two phases, and the three defects live between them:

1. `create_DFS_traversal_tree` (`operator.cpp:3929-3956`) runs Dijkstra. Each
   popped arrival is settled in `total_cost_`, expanded *at most once*, and
   registers itself as a successor in `next_edges_`.
2. `create_path` (`:3860-3925`) enumerates paths over `next_edges_` and
   re-evaluates **nothing**: no weight lambda, no filter lambda, no uniqueness
   check, only a `cheapest_cost_` bound.

**5438.** The memo key is coarser than the successor-map key. `create_state`
(`:3749-3751`) discards the depth when there is no upper bound:

```cpp
auto create_state = [this](const VertexAccessor &vertex, int64_t depth) {
  return std::make_pair(vertex, upper_bound_set_ ? depth : 0);
};
```

while `next_edges_` is keyed `(vertex, depth)` and reconstruction looks it up
at the stack depth it has reached (`:3898`). A node's successor list is filed
under the single depth at which that node was expanded. A second, equal-weight
arrival at a *different* hop count is not skipped, but is not expanded either,
so its layer of `next_edges_` is never created and the branch dies in
reconstruction. Any bound at or above the longer path's length makes both paths
appear, which pins the mechanism exactly; a tie at equal depth is also fine, so
it is the depth mismatch and not ties in general.

**5439.** The filter lambda is evaluated only inside the expansion phase, i.e.
only on the first arrival for a memo state, against whichever prefix won the
heap. Reconstruction routes every other prefix through the same successor entry
without re-checking. Which way the bug shows is decided by heap order, not by
the data: mirroring the reported filter to accept `B` instead of `A` returns
**no rows at all**, though a satisfying path exists. Making the two prefixes
unequal in weight, so no merge happens, gives the correct answer.

**5400.** The cursor enforces no relationship uniqueness anywhere; uniqueness
is an emergent property of strictly positive weights. At weight 0 three things
conspire: the `visited_cost_` prune (`:3794`) only rejects a *strictly worse*
arrival, so an equal-cost revisit is always admitted; the start vertex is never
inserted into `total_cost_`, because `expand_from_vertex` is called directly at
`:4023` bypassing the queue, so returning to the start expands it a second
time; and `next_edges_` is depth-layered, so one stored edge legitimately
appears at several layers. Controls: weight 1 undirected, or weight 0 directed,
each give one path, and `*WSHORTEST` is structurally immune. With an upper
bound a non-start zero-weight revisit duplicates too, so the general statement
is "no uniqueness check plus a non-positive-cost cycle".

### 5463 — the weight lambda is not consulted when flipping an expansion

`can_flip` in `src/query/plan/variable_start_planner.cpp:84-98` inspects only
the *filter* lambda:

```cpp
bool can_flip = true;
if (expansion.edge->filter_lambda_.accumulated_path) {
  can_flip = false;
} else if (expansion.edge->filter_lambda_.expression && expansion.edge->filter_lambda_.inner_node) {
  ...
```

`weight_lambda_` is never examined; the symbol does not occur in the file. With
the destination already bound the expansion is flipped, and `is_flipped`
becomes `is_reverse_`. But `is_reverse_` only affects the order edges are
written to the frame: the weight lambda's `n` is bound to the vertex expanded
to *in search order*, which under a flip is the path predecessor.

Minimal case, two nodes and one edge, where the lambda's value is itself the
observable so no tie-breaking is involved:

```cypher
CREATE (a:N {id:'A'})-[:R]->(c:N {id:'C'});
MATCH (c:N {id:'C'}) MATCH p=(a:N {id:'A'})-[:R*WSHORTEST
  (r,n | CASE WHEN startNode(r) = n THEN 1 ELSE 100 END) tw]->(c) RETURN tw;   -- 101
MATCH p=(a:N {id:'A'})-[:R*WSHORTEST
  (r,n | CASE WHEN startNode(r) = n THEN 1 ELSE 100 END) tw]->(c:N {id:'C'}) RETURN tw;  -- 200
```

Identical graph and pattern; the answer is decided by planner choice.
`*ALLSHORTEST` has the same defect. The existing guard works, it just does not
cover the weight lambda: a `*BFS` whose filter lambda references `n` is
correctly not flipped.

### 5484 — ORDER BY eliminated above a multi-row-driven index scan

Two cooperating defects.

**The eliminator never looks at the scan's input.** Dropping an `OrderBy` above
an index scan is sound because the scan emits rows in property order, which
holds per *invocation*. With a non-`Once` input the scan is reopened once per
input row and emits one sorted run per row.
`WalkAndCheckOrderPreserving` (`order_by_elimination.hpp:226`) only walks
*upward*, between the scan and the `OrderBy`. The sole input-shaped test is one
hardcoded special case at `index_lookup.hpp:366`:

```cpp
bool const fed_by_unwind = target->input() && target->input()->GetTypeInfo() == Unwind::kType;
```

One operator type, one level deep. Its own comment states the general principle
but implements it only for a directly attached `Unwind`. The missing condition
is that the scan's input be a provably single-row subtree.

**A nested ORDER BY masks the disqualifying notification.** A `ScanAll` with no
usable index notifies `std::nullopt`, which would clear
`order_preserving_path`, but `ActiveContext()` (`:139`) returns only the top of
the stack. The driving `WITH ... ORDER BY v DESC` pushes a second context that
absorbs the notification, and the outer context never learns an unordered scan
exists beneath it.

Both are load-bearing for the reported query: removing the inner `ORDER BY`
makes it correct again. Contrasts measured: a directly attached `UNWIND` is
correctly kept; `ORDER BY x DESC` is kept, since the direction no longer
matches the index; `LIMIT 1` on the driving input is accidentally right with one
driving row while the `OrderBy` is still eliminated, and `LIMIT 2` is wrong
again.

### 5377 and 4545 — one condition, two outcomes

Both are a pattern-comprehension filter the enclosing plan can never consume.

**5377.** A comprehension in `RETURN`/`WITH` is planned by
`PlanPatternComprehension` via `PlanMatching`. One in filter position goes
through a separate parallel function, `MakePatternComprehensionFilter`
(`src/query/plan/rule_based_planner.hpp:1891`), which declares its own **empty**
named paths and has no leftover-filter guard:

```cpp
std::unordered_map<Symbol, std::vector<Symbol>> named_paths;   // matching.named_paths ignored
last_op = HandleExpansions(..., named_paths, filters, storage::View::OLD);
// no filters.empty() check
```

`matching.named_paths` *is* populated (`preprocess.cpp:1212`); it is simply
never passed in. So no `ConstructNamedPath` is generated, `p` is never bound,
the filter `length(p) = 2` can never have all its symbols bound, and it is
silently destroyed with the local vector. `EXPLAIN` shows both
`Filter Generic {p}` and `ConstructNamedPath` present in `RETURN` position and
absent in filter position.

The contrasts localise it exactly: an unnamed path with a non-path predicate is
correct, a *named* path with a non-path predicate is correct, and in a mixed
conjunction only the term over `p` vanishes. So naming `p` is harmless; only a
predicate *over* `p` is lost.

Extra symptom, same hole, not in the issue: with `p` in the result expression
(`size([p=(n)-[:R]->(m) | p]) > 0`) the `Produce` reads an unwritten frame slot
and `nodes(p)` yields null.

**4545.** Not MERGE-specific. `add_properties` (`preprocess.cpp:482`) turns
`{k: expr}` into an equality filter and collects its symbols with
`UsedSymbolsCollector`, whose `Visit(Identifier)` (`preprocess.hpp:94-98`)
admits every *user-declared* identifier found inside a comprehension's pattern:

```cpp
const bool is_ordinary_flow = in_pattern_comprehension_depth == 0;
if (is_ordinary_flow) {
  symbols_.insert(symbol_table_.at(ident));
} else if (ident.user_declared_) {   // cannot tell an outer name from the comprehension's own variable
```

That branch exists to catch an outer name read inside a comprehension's
pattern, but it cannot distinguish one from the comprehension's own variable.
So `r0` lands in the property filter's used symbols, is bound only inside the
comprehension's own branch, and the filter is unconsumable forever;
`PlanMatching`'s guard (`rule_based_planner.hpp:1097`) then throws. MERGE is
merely the first planner to reach that guard.

The discriminator is exactly `user_declared_`:
`MATCH (n {k:[(a)--()|1]}) RETURN 1` fails and the all-anonymous
`MATCH (n {k:[()--()|1]}) RETURN 1` succeeds. The reported comparison is
incidental, and an edge property map fails the same way.

The two are the same condition with different endings: 4545's filter is
over-attributed and a guard turns that into a loud planner bug, while 5377's is
correctly attributed but its binding operator is never generated and *no guard
exists*, so it is dropped and the query returns a wrong answer. Adding the
missing guard to `MakePatternComprehensionFilter` would turn 5377 from a silent
wrong answer into a 4545-style error; the real fix is to pass
`matching.named_paths` through.

### 5399 — edge-index scans double every undirected edge

`ScanAllByEdgeCursor::Pull` (`src/query/plan/operator.cpp:1270-1278`) emits
every `BOTH`-direction edge twice, once as `(From,To)` and once as `(To,From)`,
with no self-loop guard:

```cpp
} else {
  // both, need to output the edge twice
  if (!do_reverse_output_) {
    output_expansion(edge, false);
    do_reverse_output_ = true;
    return true;
  }
  output_expansion(edge, true);
}
```

For a self-loop both emissions are the identical tuple, so one edge becomes two
rows. The non-indexed `Expand` path has the correct semantics and already
contains exactly the guard the scan cursor lacks, at `:1971`:

```cpp
if (self_.common_.direction == EdgeAtom::Direction::BOTH && edge.IsCycle()) continue;
```

Which is right: a separate Neo4j 2026.06.0 check on the same data returns the
self-loop once, so `Expand` is correct and the scan cursors are wrong. Normal
non-loop edges correctly give two rows on both paths, so the defect is specific
to self-loops.

Blast radius: all the concrete edge-scan operators share this one cursor, so
`ScanAllByEdgeType`, `ScanAllByEdgeTypeProperty`, `ScanAllByEdgeProperty` and
`ScanAllByEdgeId` are each affected, confirmed by measurement.
`ScanChunkByEdge` inherits the same `Pull` and was not probed.

### 4737 — two independent defects

**Narrowing before validation.** In
`Endpoint::ParseAndCreateSocketOrAddress` (`src/io/network/endpoint.cpp:162`)
the port is narrowed inside the lambda that produces it and only then
validated. `ValidatePort` takes `std::optional<uint16_t>`, so **both of its
range checks are dead code by construction**: `port < 0` cannot hold for an
unsigned type and `port > std::numeric_limits<uint16_t>::max()` cannot hold for
a value of that type. It can only reject `nullopt`. Measured: `-1` becomes
65535, `70000` becomes 4464, `65536` becomes 0, and port 0 is accepted
outright.

`Error: 5` is `RegisterReplicaError::ERROR_ACCEPTING_MAIN`, printed as a raw
enum ordinal by the generic fallback in `interpreter.cpp`.

**No rollback on handshake failure**, and this one is not port-specific.
`replication_handler.hpp:303-325` persists the entry and then returns the error
without undoing it:

```cpp
auto maybe_client = locked_repl_state->RegisterReplica(config);   // persists
...
if (!replication_coordination_glue::SendSwapMainUUIDRpc(...)) {
  return std::unexpected{RegisterReplicaError::ERROR_ACCEPTING_MAIN};   // no rollback
}
```

The per-database-client failure path in the same file does roll back. That the
two defects are independent was shown by registering a perfectly legal but
unreachable port, which also fails and also leaves the entry behind.

The sibling path is correct: `SET REPLICATION ROLE TO REPLICA`
(`src/query/interpreter.cpp:445`) validates the un-narrowed `int64_t` before
casting. Only `REGISTER REPLICA` narrows first.

### 4757 — duplicate generated column names

The generated column name is derived from the **stripped** query text, after
literals have been replaced by placeholders, so two distinct expressions
collapse to one name and the duplicate-name check rejects the query. The error
messages show the stripped form directly: `round(0.0)` for
`round(2.5), round(3.5)`, `"a"STARTSWITH"a"`, and `-0%0`. Neo4j and FalkorDB
run all three. Whether the right fix is to name columns from the original text
or to stop applying the duplicate check to generated names was not settled.

### 4462 — pymgclient aborts fetching a point

Two defects, and the second is the serious one.

mgclient's own header defines the types (`mgclient.h:172-173`), but
pymgclient's `mg_value_to_py_object` (`src/glue.c:527`) has no case for either,
so a point falls to `default:`, sets `RuntimeError` and returns NULL.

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

`Py_BEGIN_ALLOW_THREADS` appears **zero** times in pymgclient's C sources, so
every blocking socket operation holds the GIL: connect, run, pull and fetch
alike. Confirmed on Linux by a blocked connect freezing the whole interpreter,
including the main thread's own `time.sleep`.

## Found while narrowing, not among the reported issues

- **The weight lambda is evaluated once for the seed vertex with a null edge.**
  Its contribution is folded into the total, so a lambda that does not
  reference `r` double-counts: `*WSHORTEST (r,n|1) tw` over a single edge
  returns `tw = 2`. Property lambdas like `r.w` escape only accidentally, since
  `r.w` on a null `r` is null and the accumulator returns early. Under a flip
  the seed evaluation also binds `n` to the query's destination, so even an
  orientation-insensitive but node-dependent lambda attributes costs to the
  wrong endpoint.
- **`INT64_MIN % -1`** crashes exactly as the division does; the issue mentions
  only division.
- **5399's doubling affects every edge-index scan operator**, not only the
  edge-type one in the report.
- **5483 affects `COLLECT {}` and pattern comprehensions**, not only
  `COUNT {}`.

## Clusters worth fixing together

- **5438, 5439, 5400** are three faces of the two-phase seam in
  `ExpandAllShortestPathsCursor`: a memo key coarser than the successor-map
  key, a filter evaluated against one representative prefix, and no uniqueness
  check at all. Worth reading that cursor once for all three.
- **5377 and 4545** are one condition with two endings; fixing the guard
  converts the silent one into the loud one.
- **5489 and 5462** are both a disagreement between a visited set and a filter,
  but in opposite directions and in different operators: 5462 loses rows
  (incompleteness in `SingleSourceShortestPathCursor`), 5489 gains them
  (unsoundness in `PruningBFSCursor`). They need separate fixes.
- **5489 and 5483 are not the same defect**, though both surface only when
  `DISTINCT` licenses the pruning substitution. Fixing the rewriter would hide
  5489's symptom in the `COUNT {}` shape while leaving the cursor wrong.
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
- 4736's undefined behaviour is also build-specific in its symptom: this build
  reads zeros, and a Debug build with `_GLIBCXX_ASSERTIONS` would likely abort
  at the dereference instead.
