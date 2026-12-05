# The plan_v2 e-graph: fundamentals

This specifies the e-graph at the centre of planner v2. It covers how a term is
interned, how equalities are recorded and repaired, and how a rewrite rule finds its
matches. It then covers how equality saturation is driven and stopped, how per-class
facts are kept, and how one term is extracted back out. It is written so that someone
can build an equivalent engine, or change this one, without asking a question.

The one sentence to leave with: every structure here is append-only or widening, and
every expensive invariant is repaired in batches at a point the caller can name. That
batching is what makes incremental arming and the match cache sound.

**Revision.** Extracted from `origin/egraph-cpp/8-findings` at `528227701a`, the top of
the eight-branch stack. Sections and rows tagged **[stack]** describe what that stack adds
over `origin/master`; everything untagged is on master today and can be read there.
Nothing here is unbuilt: there is no speculative section, and every pitfall listed has
bitten.

## Conventions

| Field | Value |
| --- | --- |
| Identity, e-class | `EClassId`, a 32-bit index into the union-find. Equal only after `find`; a raw id may name a class that has been absorbed |
| Identity, e-node | `ENodeId`, a 32-bit index into e-node storage. An e-node's id is the id its birth e-class was minted with, so `find(enode_id)` gives the class holding it |
| Identity, e-node value | symbol, child e-class ids after canonicalisation, and a 64-bit disambiguator. Two e-nodes are the same value exactly when those agree |
| Ordering | The symbol index lists each symbol's e-classes ascending by id **[stack]**; rebuild repairs a round's classes ascending by id **[stack]**; the class table iterates in id order **[stack]**. No step reads hash iteration order into its own output |
| Mutability | Facts widen and never retract. E-node storage and the arena only append. A parent list only appends and compacts |
| Invariant timing | Congruence and the hash-cons are repaired by `rebuild`, not by `merge`. Between a merge and the next rebuild the graph is deliberately inconsistent, and `needs_rebuild()` says so |
| Error model | Exceptions. A pattern too complex throws `std::overflow_error` at compile time; a rule with no variable throws `std::invalid_argument`; a contradictory analysis merge throws and leaves a graph that may only be destroyed. Everything else is an assertion, which a fuzz build keeps active regardless of build type |
| Threading | Single-threaded throughout. No structure here is safe to share |
| Determinism | No randomness and no seed. The same sequence of calls gives the same graph, the same matches in the same order, and the same extracted term |
| Budget | A run stops at the first of the iteration limit, the e-node limit and the timeout, each in the constants table. All three are checked between passes, never inside one, so a single pass can overshoot |

## 1. Scope

- **In:** the e-graph (union-find, hash-cons, e-classes, e-nodes, parent lists) and
  deferred congruence repair. E-class analysis and its refresh. Pattern compilation and
  the matching virtual machine. The rewrite rule and rule set, the saturation loop and
  its two drivers, incremental arming, and the two extraction stages.

- **Out:** which rewrite rules the Cypher planner registers, what its symbols mean, what
  its analysis facts are, and what its cost model charges. Those belong to the domain on
  top of this library. The engine never spells a symbol: it takes `Symbol` and
  `Analysis` as parameters and recovers them from the graph type.

- **Not here:** query lowering into symbols, and the plan built back out of an extracted
  term. The planner's own translation layer owns both, and they run either side of
  everything below. Also not here: the physical plan, the cost model's coefficients, and
  benchmark numbers.

Words used throughout.

An **e-node** is one operator applied to child e-classes: a symbol, a list of child
e-class ids, and a disambiguator that separates leaves carrying different payloads.

An **e-class** is a set of e-nodes asserted to be equivalent, plus its analysis facts
and its parent list. The **parent list** of a class holds every e-node naming it as a
child, which is what makes congruence repair local.

The **hash-cons** maps an e-node value to the e-node holding it, so building the same
value twice gives one e-node.

**Congruence** is the closure rule that two e-nodes with the same symbol and pairwise
equivalent children are themselves equivalent.

**Equality saturation** is applying every rewrite rule repeatedly, recording each
rewrite as an equality rather than a replacement, until nothing new can be learned. A
**pass** is one sweep of the rule set. A **rule is armed** for a pass when a change
could newly enable it. The **active set** is the classes a pass may restrict root
iteration to.

A **match** is one tuple of e-class ids, one per pattern variable. **Extraction** is
choosing one e-node per reachable class so that the result is a single term.

External: query-term, pattern-set, rule-set, cost-model, wall-clock.

`query-term` is the expression the caller builds. `pattern-set` and `rule-set` are the
patterns and rules the domain registers. `cost-model` is the domain's cost function.
`wall-clock` is the steady clock the saturation loop reads.

## 2. intern: build an e-node, or find the one that exists

When: the caller builds a term, or a rule's apply mints a node.
Reads: query-term, union-find, hashcons, class-table, analysis-facts
Writes: union-find, hashcons, enode-storage, class-table, canonical-id-list, parent-lists, analysis-facts, touched-list, analysis-dirty-list, dead-enode-marks, new-eclass-list

Every child id is canonicalised first, then the e-node value is looked up in the
hash-cons. A hit returns the existing e-class and e-node and inserts nothing, so the
graph holds one e-node per distinct value.

A miss mints one union-find element, whose index becomes both the new e-class id and the
new e-node id. The e-node is appended to storage and entered in the hash-cons, the class
holding it is created, and the new e-node is appended to each distinct child's parent
list.

The hash-cons entry names the e-node and not its e-class **[stack]**. A merge therefore
leaves every entry of the merged classes correct, and the current class of an entry is
`find` of the e-node's own id. On master the entry carried an e-class id that every
lookup had to canonicalise on read.

A caller reaching this through the typed layer calls `Make<S>(args...)`, which asks the
symbol's traits to lower the arguments and to seed the new class's facts. The seed must
be a pure function of the e-node's identity, because on a hash-cons hit the new seed is
discarded and the existing class keeps its own. That requirement is enforced rather than
documented. Every hit merges the discarded seed against the kept facts, which is a no-op
when they agree and throws when they do not.

A rule's apply records each fresh insert in `new-eclass-list`, so the pass can index
exactly the classes that are new.

## 3. compile: a pattern set becomes bytecode

When: a rule is built.
Reads: pattern-set
Writes: compiled-bytecode, arming-index

One rule holds one or more patterns and matches their conjunction, joined on the
variables they share. The compiler turns the whole set into a single bytecode program
for a register machine, which the executor interprets with computed-goto dispatch.

Three decisions are made before any instruction is emitted, and all three are pure
functions of the patterns.

The **entry** of a pattern is where matching starts. It is the deepest symbol node, or
the deepest node binding a variable an earlier pattern already bound. The second case is
what lets a join start from the bound position instead of from the root. The entry's
path to the root is recorded, and the walk up it becomes a chain of parent iterations.
Starting deep and walking up is what makes a pattern with a selective leaf cheap.

The **join order** fixes which pattern is emitted first and which join on it.

The **emission plan** orders fragments: every iteration over e-classes is emitted before
every e-node verification. One exception overrides that. A pattern whose join variable
is bound below an earlier pattern's entry forces that earlier verification out first.
Getting the exception wrong hung the compiler, which is pitfall 2.

Instructions are 8 bytes and aligned to 8 **[stack]**, so dispatch fetches one in a
single load. The set is eighteen opcodes: `LoadChild`, `LoadChildBind`,
`GetENodeEClass`, the four iterate-and-advance pairs over e-nodes, all canonical
e-classes, a symbol's e-classes and parents, `CheckSymbolArity`, `BindSlot`,
`CheckSlot`, `CheckEClassEq`, `Jump`, `Yield` and `Halt`. The stack fuses what master
emitted as pairs: a child load that binds a slot, and one check covering symbol and
arity together. It also drops `MarkSeen`, whose per-slot pruning was unsound, and
`IterENodes`' target, since a class always holds an e-node.

A pattern that binds no variable is rejected, by the rule builder so that the error
names the rule, and by the compiler itself **[stack]**. The symbol table is limited to
what a one-byte operand can index, and a pattern needing more throws.

## 4. validate: the bytecode's own contract

When: a compiled matcher is built in a test or a fuzz harness.
Reads: compiled-bytecode
Writes: validator-verdict (terminal)

The compiler and the executor meet at a contract the executor cannot check at run time
without paying for it on every instruction:

- jump targets in bounds, and register, slot and symbol indices in bounds;
- iterate and advance paired on the same register;
- each backtrack landing on an advance or on the halt;
- registers written before they are read;
- sibling child loads not buried in a nested loop;
- the binding order agreeing with the code.

`ValidateBytecodeInvariants` checks all of it in eight phases, ordered so that a later
phase may rely on an earlier one having passed. It is the oracle the contract fuzzer
runs after every compile **[stack]**. The same validator runs over every pattern in the
compiler's unit suite, so a new case is checked by construction.

Disassembled bytecode is also pinned by approval snapshots, which is what makes an
unintended change in emission visible in review.

## 5. prime-facts: derive what the graph as handed over already implies

When: a saturation run starts, before the first arm.
Reads: analysis-dirty-list, class-table, parent-lists, enode-storage, union-find, analysis-facts
Writes: analysis-facts, touched-list, analysis-dirty-list

A caller can build a term whose fact only a symbol's `update` can establish, since a
seed sees its children's facts only as they stood when the e-node was built. A pass
derives facts at its end, which is too late to arm anything for itself, so the first
derivation runs before the first pass. Without it, a caller capping the pass count could
spend its whole budget before a rule gated on a fact was ever enabled.

The propagation is the same walk described under refresh-facts below.

## 6. arm: decide which rules the coming pass runs

When: each pass begins, under the incremental driver only.
Reads: touched-list, class-table, parent-lists, enode-storage, union-find, arming-index
Writes: armed-set, active-set, touched-list

The driver is the seam the loop is written against, and there are two.

`FullDriver` arms nothing, so every rule runs every pass, and it never clears the
touched list. It is the reference behaviour and the differential oracle.

`IncrementalDriver` runs only the rules a change could newly enable. It drains the
touched list at the start of each pass, so a pass captures only what it changed.

Arming never runs the matcher. One walk up parent edges from the touched classes,
bounded by the deepest pattern in the rule set, records the shallowest hop at which each
symbol is reached. A rule indexed under a symbol is armed when that symbol is reached
within its pattern's depth. A symbol at hop `h` can only re-enable a pattern of depth at
least `h`. A rule with a symbol-less pattern root is always armed, since any change
could enable it. The first arm after a reset arms everything.

The same walk yields the active set as a by-product: the touched classes and their
direct parents. The restriction applies only to a root-symbol iteration, and only for a
rule where it is sound, which needs a single pattern whose only symbol node is its root.
For anything else the entry e-class can sit below the root, the active set does not
contain it, and restricting would lose matches. A large active set is dropped rather
than held, since it would add cache pressure for little pruning.

Restricting to the empty set is meaningful and distinct from matching everything: it is
what a settled sparse graph gives.

## 7. match: find every match of an armed rule

When: an armed rule's turn in the pass.
Reads: compiled-bytecode, symbol-index, class-table, enode-storage, parent-lists, canonical-id-list, union-find, active-set, armed-set
Writes: match-arena, match-buffer

The executor resets its state, points its root iteration at the symbol index or at every
canonical class, and runs to the halt. Slot values are canonical, because a child load
and an e-class fetch both canonicalise, and the index's entries are canonicalised on
read. A match is interned into the arena as a tuple of slot values, and the buffer holds
offsets rather than tuples.

Each distinct tuple is emitted exactly once per execution, and none is lost **[stack]**.
One tuple can be reached along several paths, through different e-nodes or different
wildcard choices. So `Yield` interns the tuple and keeps it only if the set of tuples
yielded in this execution does not already hold it, discarding the arena's last row
otherwise. The set stores arena offsets and compares them by the bindings they name, so
a tuple costs one hash insert and no copy.

Master instead pruned bindings against a per-slot set of explored values, which both
lost matches and repeated them: pitfall 1.

The set is cleared per execution and keeps its buckets across rules **[stack]**, so a
long pass pays for its capacity once. It is scratch internal to this step, which is why
the declaration does not list it: no later step reads it, and nothing outside the
executor can.

## 8. apply: turn matches into equalities

When: after a rule's match, in the same pass.
Reads: match-buffer, match-arena, rule-set, analysis-facts, union-find
Writes: union-find, class-table, hashcons, enode-storage, parent-lists, analysis-facts, rebuild-worklist, touched-list, retired-list, analysis-dirty-list, canonical-id-list, new-eclass-list, pass-counters

The rule's apply function is called once per match with the bindings resolved. It may
read the matched classes' facts, mint new nodes through the typed `Make<S>`, and merge
classes.

A merge joins the two classes in the union-find and merges their analyses. It folds the
absorbed class's e-nodes and parents into the survivor, queues the survivor for rebuild,
announces it as touched, and records the absorbed id as retired **[stack]**.

Two consequences a rule author has to know. A binding is canonical as of when the match
was made, and an earlier match in the same apply can have made it stale. A rule reading
one must canonicalise first. Only merges count as rewrites, so a rule that mints
content without pairing it with a merge contributes nothing the loop's stopping test can
see.

The analyses merge after the union-find join, so a throwing merge leaves a graph that
may only be destroyed.

## 9. rebuild: restore the hash-cons and congruence

When: after every rule has run, if anything merged.
Reads: rebuild-worklist, class-table, enode-storage, hashcons, parent-lists, union-find, dead-enode-marks
Writes: hashcons, class-table, parent-lists, union-find, rebuild-worklist, retired-list, touched-list, analysis-dirty-list, dead-enode-marks, canonical-id-list, num-dead-nodes

Each round takes what the worklist holds, canonicalises and dedupes it at once, and
repairs those classes in ascending id order **[stack]**. Merges a round makes queue
their survivors for the next round, and the loop runs until the worklist is empty.
Master instead processed the worklist in fixed-size chunks.

Repairing one class means re-entering each of its e-nodes in the hash-cons under its
canonical form. An e-node whose children are all canonical already is left alone
**[stack]**, which is most of a merged class's e-nodes and so most of what repair would
otherwise cost. If the canonical form is one another e-node already holds, the two
classes merge and this e-node is dropped as a duplicate.

Congruence is then closed through the parent list. The hash-cons groups congruent
parents by itself: the first of a group re-enters it in canonical form, and each later
one finds that entry, merges into it and is dropped. The list is copied before the walk,
because a merge inside it can move the class's own list.

A dropped e-node is marked dead and its children are queued. The children's lists drop
it when rebuild compacts them, at the end of the rebuild **[stack]**. A list may hold an
e-node twice, which a merge of two classes sharing a parent produces, and compaction
removes repeats and dead entries in one linear pass. Master removed each entry eagerly
from a hash set per class.

After a rebuild, every e-node id a caller held may be dead. Re-read them from the class.

## 10. retire-index: drop the ids a merge absorbed

When: after each pass's rebuild.
Reads: retired-list, union-find, symbol-index
Writes: symbol-index, retired-list

An absorbed id still resolves to the surviving class, so an entry left behind makes root
iteration visit that class once per absorbed id. Dropping the entry is not enough on its
own: the survivor now holds the absorbed class's e-nodes, so a symbol only those held
would lose its last entry. Each retired id is therefore renamed to its survivor, and the
list is drained **[stack]**. Master left the stale entries in place and relied on the
executor canonicalising, which was sound but let the index grow without bound.

## 11. refresh-facts: recompute what a merge made derivable

When: after each pass's rebuild and index retirement.
Reads: analysis-dirty-list, class-table, parent-lists, enode-storage, union-find, analysis-facts
Writes: analysis-facts, touched-list, analysis-dirty-list, pass-counters

A merge widens only the class it merged, never a parent whose own facts came from it.
This phase closes that gap. The change list is canonicalised and deduped, by marking a
byte per class id **[stack]**. Each named class then contributes both its own e-nodes
and the e-nodes reading it. The walk is per e-node rather than per class, because a
class gathers every equivalent form of an expression and only the form whose child moved
has anything to say. A class whose facts widen is announced as touched, and its readers
are queued.

Termination rests on two properties of a symbol's `update`: it is a pure function of its
arguments, and it only ever adds a fact. A debug assertion applies each update twice and
fails if the second application claims a change. An update that reports a change it
never made would revisit an e-node without bound, once a merge had made a class its own
ancestor.

A graph whose symbols derive nothing declares so once, and then the whole phase costs
nothing.

## 12. index-new: index the classes the pass created

When: after each pass's refresh, if the pass created any class.
Reads: new-eclass-list, class-table, enode-storage, union-find
Writes: symbol-index

Each new class's e-nodes contribute their symbols. Lists stay ascending by id, and any
list an append left out of order is sorted and deduped before the call returns
**[stack]**. A full rebuild of the index is available for a caller that has mutated the
graph outside the engine.

## 13. stop-test: decide whether another pass can learn anything

When: between passes.
Reads: pass-counters, union-find, wall-clock
Writes: stop-reason (terminal)

A pass that rewrote nothing is a fixpoint only if it also learned nothing. Its refresh
can still derive a fact, and the rules gated on that fact are armed for the pass after,
which stopping on the rewrite count alone would never run. Facts only widen, so the
passes this keeps alive are bounded by what is left to learn.

Otherwise the loop stops on the iteration limit, the e-node limit or the timeout, and
reports which. Incremental saturation reaches the same fixpoint as full saturation given
enough passes, and may need a few more. A run cut short by a limit leaves a graph that
is less saturated, never incorrect.

## 14. frontiers: cost every reachable class, bottom up

When: extraction, once the graph is saturated.
Reads: class-table, enode-storage, canonical-id-list, union-find, cost-model
Writes: frontier-map

A recursive descent from the root class costs each e-node from its children's costs and
folds the results across the e-nodes of a class. A class on the current recursion path
has no cost yet, which is how a cycle is detected and excluded rather than followed.
Each recursion frame takes its own children-cost buffer from a pool, since the recursive
call happens inside the per-e-node loop and one shared buffer would be clobbered. The
map is reserved up front so that no rehash invalidates a pointer held across the
recursion.

The cost model is the domain's. The library requires only that a cost is copyable, that
two can be folded, and that one resolves to the chosen e-node and its cost.

## 15. resolve: choose one e-node per position

When: after frontiers.
Reads: frontier-map, class-table, enode-storage
Writes: build-order (terminal)

A post-order walk from the root key emits one entry per visited position, children
before parents, each naming the chosen e-node and the window of its children's
positions. The result is a term a builder can walk in order.

A position is keyed by its class, plus whatever else the domain needs to tell two visits
of the same class apart. The library reads only the class out of that key.

## 16. Deciding and executing

The deciding half is pure and testable with no graph. It holds the compiler and its
three decisions, the arming index, the soundness gate on root restriction, the cost
model, and the bytecode validator. The executing half mutates the graph: the matcher,
apply, rebuild, the refresh and the index.

| Function | From | To |
| --- | --- | --- |
| `compile` | patterns | bytecode and metadata |
| `compute_entry` | a pattern, the bound variables | entry node, path to root, binding |
| `compute_emit_plan` | patterns | join order, ordered fragments |
| `from_pattern_arms` | pattern roots and depths | arming index |
| `collect_armed` | symbol-to-hop map, arming index | armed rule set |
| `supports_active_root_restriction` | patterns | whether restriction is sound |
| cost model's call operator | an e-node, its children's costs | that e-node's cost |
| `ValidateBytecodeInvariants` | bytecode | a verdict and a disassembly |

Five oracles hold the fast paths to a slower reference. Each says what counts as equal.

- **Full against incremental saturation.** Two graphs built identically, one driven by
  each driver, over several rounds on a persistent rewriter. Equal means the same merge
  partition over a frozen probe set, the same propagated facts, and the same counts. A
  divergence means arming skipped a rule.

- **Changed against everything, for the analysis.** The full sweep reaches the same
  fixpoint by definition, so it is the reference the incremental walk is held to. Equal
  means the same facts per class.

- **egglog, for matching.** The same graph and pattern expressed as an egglog program.
  Equal means the same number of matches. The harness writes a fixed temporary path, so
  it must run single-process.

- **Congruence closure, for rebuild.** After a rebuild, no two e-nodes in different
  classes may share a canonical form. Checked by walking every class.

- **The touched-set audit, in debug builds.** The analysis of every class is snapshotted
  before a pass and compared after. A fact that moved without its class being announced
  fails the audit. Incremental arming reads nothing else, so it would skip a rule that
  full saturation fires.

Determinism is what makes the first four meaningful and the approval snapshots stable.
No step reads hash iteration order into its output at this revision. Slot numbering was
the one exception, and the stack made it independent of hash order.

## 17. Constants

| Constant | Default | Why |
| --- | --- | --- |
| Saturation iteration limit | 10 | A soft cap so a runaway rule set cannot spin. No recorded reason for the value, and it has not changed since the rewrite engine was added. Scaled to nothing, so a deeper rule set needs the caller to raise it |
| E-node limit | 10000 | Bounds how large saturation may let the graph grow. No recorded reason for the value. Counts e-nodes ever created, dead ones included, so a rebuild-heavy run reaches it sooner than the live count suggests |
| Saturation timeout | 1000 ms | The wall-clock budget. Checked between passes only, so one pass may overshoot it |
| Default class capacity | 256 | Reserved for both the class table and the hash-cons at construction. The code calls it an ok default, and no reason beyond that survives |
| E-nodes held inline per class | 4 | Most classes hold a handful of equivalent forms, and spilling to the heap for the common case would cost an indirection per read |
| Children held inline per e-node | 2 | Unary and binary operators are the bulk of any symbol set, so those allocate nothing |
| Slots held inline per match | 8 | A pattern with more variables than this spills once per execution, not per match |
| E-node storage first segment | 16 | Segments double from here. Elements never move, so a reference survives growth, and an index costs a bit-width and two shifts rather than the division a deque block map needs **[stack]** |
| Union-find rank width | 8 bits | A root of rank r has at least 2^r members and ids are 32-bit, so a rank never exceeds 31. Asserted statically against the id width, so widening ids re-checks it |
| Registers per file | 256 | One per value a one-byte operand can name, held in the state rather than behind a pointer so that an access is an offset |
| Symbol table limit | 255 | Every symbol node takes an e-node register, so the register width bounds the table. A pattern needing more throws rather than emitting bytecode that cannot address it |
| Instruction size | 8 bytes, aligned to 8 | Dispatch fetches one in a single load. Tied to the operand set: the fused opcodes added a second one-byte operand, and six bytes would have straddled **[stack]** |
| Jump target width | 16 bits | Bounds a compiled pattern's length. No pattern the compiler accepts comes close, since the symbol table limit binds first |
| Slot and variable width | 8 bits | Bounds the variables in one rule's pattern set |
| Active-set sparsity threshold | half the class count | Above this the set is dropped and arming falls back to symbol granularity, because holding a large set live adds cache pressure for little pruning. Scaled to the graph, not absolute |
| Retire probe-or-scan threshold | retired count times the list's bit width, against its length | Picks a binary search per retired id over a long list, or one marked scan when many ids retire. Scaled to both inputs **[stack]** |
| Tuple hash multiplier | `0x517cc1b727220a95` | FxHash's constant, one multiply per binding. Every yield waits on this chain before it can probe, so it is kept short, and the set mixes the result again **[stack]** |
| Rebuild batch size | removed | Master processed the rebuild worklist in chunks of a hundred. The stack takes a whole round at once, so there is no batch size to tune **[stack]** |

## 18. Pitfalls

Each of these has happened. Symptom, mechanism, remedy.

1. **Matches lost and repeated.** Pruning a binding against the values already explored
   for its slot ignores the loops that bind no slot, so a value explored under one
   candidate is refused under the next. Rebinding a slot to its current value cleared
   the later slots' sets, which let one tuple out twice. Deduplicate whole tuples at the
   yield instead, and let binding never fail.

2. **The compiler hangs on a join.** A multi-pattern rule can join on a variable an
   earlier pattern binds below its entry, so the variable only gets a register in that
   pattern's e-node verification. Emitting the joining pattern first made the register
   lookup miss, and with assertions off it read past the end of the map and never
   returned. Emit the pending verification first, and throw on a lookup that still
   misses.

3. **A parent walk drops sibling alternatives.** A step's own binding was emitted after
   its sibling subtrees, with the step's advance as the backtrack target. Once the
   binding check failed, a sibling's e-node loop was left with its remaining e-nodes
   untried. Load and bind before the siblings, where the advance is the innermost loop.

4. **An e-node id goes stale.** A rebuild drops duplicate e-nodes. The storage is still
   there and reading it is safe, but the e-node belongs to no class. Re-read ids from the
   class after any rebuild.

5. **A binding goes stale during apply.** A match's ids were canonical when the match was
   made, and an earlier match in the same apply may have merged them away. Canonicalise a
   binding before using it.

6. **Saturation stops early.** Only merges count as rewrites. A rule that mints e-nodes
   without a paired merge leaves the stopping test seeing nothing, and the loop concludes
   a fixpoint. Pair new content with a merge.

7. **A seed throws on a hash-cons hit.** A seed derived from insertion order or ambient
   state disagrees with the one the existing class kept, and the purity check on every
   hit reports it. Derive a seed from the e-node's identity alone.

8. **A symbol silently stops recomputing facts.** The engine detects the update protocol
   rather than requiring it. A misspelled name, a swapped parameter or the wrong arity
   therefore costs no error, and leaves the symbol with its seed. Taking the facts by
   value is the
   near miss that compiles, widening a copy and discarding it, which is why a reference
   parameter is part of the detection.

9. **The refresh walks without bound.** An update that answers yes without widening makes
   the walk revisit an e-node forever, once a merge has made its class its own ancestor.
   A debug assertion applies each update twice to catch it.

10. **A throwing analysis merge poisons the graph.** The union-find is joined before the
    analyses merge, so a throw leaves the two halves disagreeing. Such a graph may only
    be destroyed, and a rebuild can throw from the same place.

11. **Root restriction loses matches.** The active set holds a new match's root and its
    direct parents, not a deeper class the matcher may enter at. Applied to anything but
    a single pattern whose only symbol node is its root, it prunes entries that would
    have matched. The gate is computed once per rule and asserted at the call.

12. **The symbol index keeps ids that name nothing.** An incremental index update only
    adds. Without the retirement step the absorbed ids stay, root iteration visits a
    class once per absorbed id, and the index grows for the life of the graph. The pass
    pairs the two, and so does each of the rewriter's own index entry points
    **[stack]**: the incremental one retires first, the full one reads the live classes
    and drops the record. A caller holding a `MatcherIndex` directly owes the pairing.

13. **A fact moves unannounced and a rule never fires.** Incremental arming reads the
    touched set and nothing else, so a fact that widens without its class being announced
    leaves every rule gated on it unarmed. An analysis holding its facts behind a
    pointer, or computing one lazily on read, does exactly this behind a const accessor.
    Hold facts by value.

14. **A latch carries another graph's ids.** The arming latch is scoped to one e-graph
    and one rule set, and its active set holds that graph's ids. Reuse needs a reset,
    which replacing the rule set does for you.

15. **The yielded set outlives what its offsets name.** The set stores arena offsets and
    resolves them through the arena on every hash and compare. Clearing the arena while
    the set still holds offsets would read off the end of the pool. What prevents it is
    one ordering: the rule clears the context, then the executor resets and clears the
    set. A yield asserts it held **[stack]**, reading an empty pool under a non-empty set
    as it broken, which costs no state of its own. Destruction is safe for a different
    reason, that the container destroys keys without consulting its hasher.

16. **Discarding the last interned match can underflow.** The discard is the undo for
    exactly one append, and the width to trim by is the caller's to get right. It names
    the match it undoes and asserts that match is the one the arena interned last
    **[stack]**.

## 19. Build order

Each step keeps every earlier one working and ends in something observable.

1. **Union-find.** Make, find with path halving, union by rank, bulk union. Observable:
   two elements report connected after a union, and the component count tracks the
   merges.

2. **E-nodes and e-classes.** An e-node value with a cached hash, canonicalisation
   against the union-find, a class holding e-nodes and a parent list. Observable:
   canonicalising an e-node whose child moved changes its hash, and leaves a leaf alone.

3. **Intern and merge.** The hash-cons, the class table, parent-list maintenance,
   deferred merge. Observable: building the same term twice gives one e-class, and a
   merge reports the surviving id while the graph says it needs a rebuild.

4. **Rebuild.** Hash-cons repair, duplicate removal, congruence through parents,
   compaction. Observable: after a rebuild no two e-nodes in different classes share a
   canonical form, and the dead count matches the duplicates removed.

   This is where the thing first becomes useful. A graph that interns, records equalities
   and repairs congruence is already a usable e-graph. Everything after it is about
   finding and applying rewrites efficiently.

5. **Patterns and the compiler.** The pattern representation, entry choice, fragment
   emission, the validator. Observable: the validator passes on every pattern in the
   suite, and the disassembly of a known pattern matches its snapshot.

6. **The matching machine.** The register file, the iterators, dispatch, tuple
   deduplication at yield. Observable: a pattern over a small graph yields exactly the
   expected tuple set, each tuple once, in a stable order.

7. **Rules and the saturation loop.** The rule, the rule set, apply, the full driver.
   Observable: a rule set reaches a fixpoint on a small term and reports saturated, and
   the per-rule counts add up to the total.

8. **The analysis.** Seeds, the refresh walk, the scoped change list. Observable: the
   incremental refresh agrees with the full sweep on the facts of every class.

9. **Incremental arming.** The arming index, the latch, the active set, the incremental
   driver. Observable: incremental saturation agrees with full saturation on the merge
   partition and the facts, over repeated rounds on one rewriter.

10. **Extraction.** Cost propagation with cycle exclusion, then resolution to a term.
    Observable: the extracted term is a tree, every position names an e-node of its
    class, and its cost equals the frontier's.

## 20. Findings from writing this

Three things surfaced from extracting the declarations above rather than from reading the
code. Each is now specified above rather than reported here, and this section records
what the extraction was worth.

- **The bulk union counted a merge per id rather than per set** **[stack]**. Its third
  pass writes the best root over every root it collected, and two ids of one set
  contribute that root twice, so the component count dropped once per id. The partition
  was right throughout, and the count has no caller outside the tests. The e-graph's own
  bulk merge passes deduplicated canonical ids, where distinct ids mean distinct roots,
  so it could not reach this. The test covering bulk union passed one representative per
  component, so it could not either. A sweep over every bulk union of three ids now
  checks the count against the roots.

- **The rewriter's incremental index update had no retirement counterpart** **[stack]**.
  Both entry points now pair the two. Pitfall 12.

- **Two orderings carried correctness with nothing asserting them** **[stack]**: the
  arena clear before the executor's reset, and the adjacency of intern and discard. Both
  are asserted, neither at the cost of state the code did not already hold. Pitfalls 15
  and 16.

## The declaration

```json
{
  "title": "plan_v2 e-graph fundamentals",
  "state": [
    {"id": "query-term", "name": "query-term", "group": "input", "source": "external"},
    {"id": "pattern-set", "name": "pattern-set", "group": "input", "source": "external"},
    {"id": "rule-set", "name": "rule-set", "group": "input", "source": "external"},
    {"id": "cost-model", "name": "cost-model", "group": "input", "source": "external"},
    {"id": "wall-clock", "name": "wall-clock", "group": "input", "source": "external"},

    {"id": "union-find", "name": "union-find", "group": "graph", "source": "persistent"},
    {"id": "hashcons", "name": "hashcons", "group": "graph", "source": "persistent"},
    {"id": "enode-storage", "name": "enode-storage", "group": "graph", "source": "persistent"},
    {"id": "class-table", "name": "class-table", "group": "graph", "source": "persistent"},
    {"id": "canonical-id-list", "name": "canonical-id-list", "group": "graph", "source": "persistent"},
    {"id": "parent-lists", "name": "parent-lists", "group": "graph", "source": "persistent"},
    {"id": "analysis-facts", "name": "analysis-facts", "group": "graph", "source": "persistent"},
    {"id": "dead-enode-marks", "name": "dead-enode-marks", "group": "graph", "source": "persistent"},
    {"id": "num-dead-nodes", "name": "num-dead-nodes", "group": "graph", "source": "persistent"},

    {"id": "rebuild-worklist", "name": "rebuild-worklist", "group": "change", "source": "transient"},
    {"id": "touched-list", "name": "touched-list", "group": "change", "source": "transient"},
    {"id": "retired-list", "name": "retired-list", "group": "change", "source": "transient"},
    {"id": "analysis-dirty-list", "name": "analysis-dirty-list", "group": "change", "source": "transient"},
    {"id": "new-eclass-list", "name": "new-eclass-list", "group": "change", "source": "transient"},

    {"id": "compiled-bytecode", "name": "compiled-bytecode", "group": "match", "source": "persistent"},
    {"id": "arming-index", "name": "arming-index", "group": "match", "source": "persistent"},
    {"id": "symbol-index", "name": "symbol-index", "group": "match", "source": "persistent"},
    {"id": "armed-set", "name": "armed-set", "group": "match", "source": "transient"},
    {"id": "active-set", "name": "active-set", "group": "match", "source": "transient"},
    {"id": "match-arena", "name": "match-arena", "group": "match", "source": "transient"},
    {"id": "match-buffer", "name": "match-buffer", "group": "match", "source": "transient"},

    {"id": "pass-counters", "name": "pass-counters", "group": "control", "source": "transient"},
    {"id": "validator-verdict", "name": "validator-verdict", "group": "output", "source": "transient"},
    {"id": "stop-reason", "name": "stop-reason", "group": "output", "source": "transient"},
    {"id": "frontier-map", "name": "frontier-map", "group": "extract", "source": "transient"},
    {"id": "build-order", "name": "build-order", "group": "output", "source": "transient"}
  ],
  "steps": [
    {"id": "intern", "name": "intern", "phase": "Build",
     "when": "the caller builds a term, or a rule's apply mints a node",
     "reads": ["query-term", "union-find", "hashcons", "class-table", "analysis-facts"],
     "writes": ["union-find", "hashcons", "enode-storage", "class-table", "canonical-id-list",
                "parent-lists", "analysis-facts", "touched-list", "analysis-dirty-list",
                "dead-enode-marks", "new-eclass-list"]},
    {"id": "compile", "name": "compile", "phase": "Build",
     "when": "a rule is built",
     "reads": ["pattern-set"], "writes": ["compiled-bytecode", "arming-index"]},
    {"id": "validate", "name": "validate", "phase": "Build",
     "when": "a compiled matcher is built in a test or a fuzz harness",
     "reads": ["compiled-bytecode"], "writes": ["validator-verdict"]},
    {"id": "prime-facts", "name": "prime-facts", "phase": "Saturate",
     "when": "a saturation run starts, before the first arm",
     "reads": ["analysis-dirty-list", "class-table", "parent-lists", "enode-storage",
               "union-find", "analysis-facts"],
     "writes": ["analysis-facts", "touched-list", "analysis-dirty-list"]},
    {"id": "arm", "name": "arm", "phase": "Saturate",
     "when": "each pass begins, under the incremental driver only",
     "reads": ["touched-list", "class-table", "parent-lists", "enode-storage", "union-find",
               "arming-index"],
     "writes": ["armed-set", "active-set", "touched-list"]},
    {"id": "match", "name": "match", "phase": "Saturate",
     "when": "an armed rule's turn in the pass",
     "reads": ["compiled-bytecode", "symbol-index", "class-table", "enode-storage",
               "parent-lists", "canonical-id-list", "union-find", "active-set", "armed-set"],
     "writes": ["match-arena", "match-buffer"]},
    {"id": "apply", "name": "apply", "phase": "Saturate",
     "when": "after a rule's match, in the same pass",
     "reads": ["match-buffer", "match-arena", "rule-set", "analysis-facts", "union-find"],
     "writes": ["union-find", "class-table", "hashcons", "enode-storage", "parent-lists",
                "analysis-facts", "rebuild-worklist", "touched-list", "retired-list",
                "analysis-dirty-list", "canonical-id-list", "new-eclass-list", "pass-counters"]},
    {"id": "rebuild", "name": "rebuild", "phase": "Saturate",
     "when": "after every rule has run, if anything merged",
     "reads": ["rebuild-worklist", "class-table", "enode-storage", "hashcons", "parent-lists",
               "union-find", "dead-enode-marks"],
     "writes": ["hashcons", "class-table", "parent-lists", "union-find", "rebuild-worklist",
                "retired-list", "touched-list", "analysis-dirty-list", "dead-enode-marks",
                "canonical-id-list", "num-dead-nodes"]},
    {"id": "retire-index", "name": "retire-index", "phase": "Saturate",
     "when": "after each pass's rebuild",
     "reads": ["retired-list", "union-find", "symbol-index"],
     "writes": ["symbol-index", "retired-list"]},
    {"id": "refresh-facts", "name": "refresh-facts", "phase": "Saturate",
     "when": "after each pass's rebuild and index retirement",
     "reads": ["analysis-dirty-list", "class-table", "parent-lists", "enode-storage",
               "union-find", "analysis-facts"],
     "writes": ["analysis-facts", "touched-list", "analysis-dirty-list", "pass-counters"]},
    {"id": "index-new", "name": "index-new", "phase": "Saturate",
     "when": "after each pass's refresh, if the pass created any class",
     "reads": ["new-eclass-list", "class-table", "enode-storage", "union-find"],
     "writes": ["symbol-index"]},
    {"id": "stop-test", "name": "stop-test", "phase": "Saturate",
     "when": "between passes",
     "reads": ["pass-counters", "union-find", "wall-clock"], "writes": ["stop-reason"]},
    {"id": "frontiers", "name": "frontiers", "phase": "Extract",
     "when": "extraction, once the graph is saturated",
     "reads": ["class-table", "enode-storage", "canonical-id-list", "union-find", "cost-model"],
     "writes": ["frontier-map"]},
    {"id": "resolve", "name": "resolve", "phase": "Extract",
     "when": "after frontiers",
     "reads": ["frontier-map", "class-table", "enode-storage"], "writes": ["build-order"]}
  ]
}
```

The figure and the cross-reference tables are generated from that block rather than
written by hand:

    python3 scripts/matrix-figure.py egraph-fundamentals.md --html -o figure.html
    python3 scripts/spec-lint.py egraph-fundamentals.md
