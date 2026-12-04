# MAGE versus Neo4j GDS comparison harness

Answers two questions for the MAGE algorithms users reach for most: does MAGE
give the right answer, and how long does it take, both against Neo4j GDS on the
same graph. NetworkX acts as a third opinion, so a disagreement between the two
engines can be attributed instead of merely noted.

## What it measures

**Correctness** respects each algorithm's invariances rather than demanding
equal numbers. Centrality scores are compared after normalisation, with the raw
scale factor reported separately, because a score is meaningful up to scale.
Component ids are arbitrary labels, so WCC is compared as a partition.
Heuristic community algorithms are scored by achieved modularity and by
agreement with a planted ground-truth partition, because their output is not
reproducible even on one engine. Similarity procedures are compared as sets of
unordered pairs.

**Determinism** repeats the same call on the same graph and counts how many
distinct answers come back. An algorithm that answers differently each run
cannot be compared with anything, including itself.

**Performance** is client wall clock, which is what a user waits for. Timings
come from a query that returns only `count(*)`, so neither engine is charged for
the per-row node lookup that GDS needs to name its results. GDS requires the
graph projected into its own in-memory store before an algorithm runs; that
projection is timed separately, and the report gives the comparison both ways,
because MAGE pays its equivalent cost inside every call.

## Running it

Start the two engines. Any ports will do; these are the defaults the runner
expects.

```bash
docker run -d --name harness-neo4j -p 7700:7687 \
  -e NEO4J_AUTH=neo4j/harnesspass \
  -e NEO4J_PLUGINS='["graph-data-science"]' \
  -e NEO4J_dbms_security_procedures_unrestricted='gds.*' \
  -e NEO4J_server_memory_heap_max__size=8G \
  -e NEO4J_server_memory_pagecache_size=2G \
  neo4j:5.26.14

docker run -d --name harness-memgraph -p 7731:7687 \
  memgraph/memgraph-mage:3.14.0 \
  --telemetry-enabled=false --log-level=WARNING \
  --storage-snapshot-on-exit=false --storage-wal-enabled=false \
  --data-recovery-on-startup=false
```

The client needs `neo4j` and `networkx`:

```bash
python3 -m venv ~/.venvs/mage-harness
~/.venvs/mage-harness/bin/pip install neo4j networkx
```

Then, from this directory:

```bash
# check both engines answer, print versions, exit
python run.py --probe

# the main sweep
python run.py --datasets sf_200,planted_1k,sf_10k,sf_100k \
  --algorithms pagerank,pagerank_threaded,wcc,louvain,leiden,betweenness,degree,knn \
  --repeats 3 --warmup 1 --determinism 5 --out results-main.json

# all-pairs similarity is slow enough to deserve its own pass
python run.py --datasets bip_1k,bip_2k,bip_3k \
  --algorithms node_similarity_jaccard \
  --repeats 2 --warmup 0 --budget 400 --determinism 2 --out results-similarity.json

python report.py results-main.json results-similarity.json --out report.md
```

Nothing else should be running: these are wall-clock measurements on a shared
machine, and the two engines are deliberately not run concurrently.

## Attributing a cost, once the harness says something is slow

The harness says which procedure is slow. Two instruments say why.

`probe/` is a query module whose procedures each do one part of what a real
procedure does and nothing else: the call itself, reading the graph through the
module API, building the `mg_graph` adjacency copy, and emitting rows in each of
the two styles the MAGE tree uses. Differencing them attributes a procedure's
runtime to a phase. `probe_py.py` repeats the same procedures in Python, which
prices the Python API against the C++ one on identical work.

```bash
cd probe
cmake -B build -S . -DCMAKE_BUILD_TYPE=Release && cmake --build build
docker cp build/probe.so harness-memgraph:/usr/lib/memgraph/query_modules/probe.so
docker cp probe_py.py   harness-memgraph:/usr/lib/memgraph/query_modules/probe_py.py
# then, with mg.load_all() called:
python decompose.py --dataset sf_100k
```

The probe links nothing: `mgp_*` is resolved from the process that loads it, so
the same build drops into any 3.x instance including the published image. Check
it against an unfamiliar binary before trusting it:

```bash
nm -D --undefined-only build/probe.so | awk '{print $2}' | grep '^mgp_' | sort -u
```

Everything that prints must appear in that binary's exported symbols.

`kernel_bench/` runs a kernel outside Memgraph, with global `operator new` and
`delete` replaced so allocations are counted, and with one variant per candidate
change. It answers whether a cost is the algorithm rather than the database, and
it measures a fix before anyone edits the module. Variants that are supposed to
agree assert that they do.

```bash
cd kernel_bench
cmake -B build -S . -DCMAKE_BUILD_TYPE=Release && cmake --build build
./build/jaccard_bench 1800 200 10
```

## Profiling the engine under a procedure

The published image runs Memgraph as uid 101 and most hosts set
`ptrace_scope=1`, so `perf` cannot attach from the host. Run it inside the
container instead, where symbols also resolve without a symfs:

```bash
docker run -d --name harness-memgraph -p 7731:7687 \
  --cap-add=PERFMON --cap-add=SYS_PTRACE --cap-add=SYS_ADMIN \
  memgraph/memgraph-mage:3.14.0 --telemetry-enabled=false --log-level=WARNING
docker exec -u 0 harness-memgraph bash -lc \
  'apt-get update -qq && apt-get install -y -qq linux-tools-generic'
docker exec -u 0 -d harness-memgraph bash -lc \
  '/usr/lib/linux-tools-*/perf record -F 997 -g -p 1 -o /tmp/p.data -- sleep 20'
```

Use the versioned binary under `/usr/lib/linux-tools-*/`: the `perf` wrapper
insists on a build matching the host kernel exactly and refuses to run
otherwise. The images carry frame pointers but no DWARF, so call graphs work
with `-g` and attribution stops at symbol granularity. Anything the compiler
inlined needs `kernel_bench` to be broken down further.

## Adding an algorithm

Add a `Spec` to `specs.py`. It needs a query per engine returning `id` and
`value` (or `id1`, `id2`, `value` for pair output), a count-only variant for
timing, the orientation GDS must project, and the result kind so the right
comparator is used. If the two procedures differ by convention rather than by
substance, say so in `notes`: the report prints those alongside the verdicts so
a reader is not left guessing whether a scale factor is a bug.

## Adding a dataset

Add a generator to `datasets.py` and register it in `CATALOG`. Generators must
be pure functions of their seed, because the same graph has to be built three
times: once per engine and once for the oracle. Node identity is the `id`
property and never an engine-internal id, which Memgraph and Neo4j assign
independently.

## Files

| file | contents |
|---|---|
| `datasets.py` | seeded generators: scale-free, bipartite, planted partition |
| `engines.py` | Bolt adapters, loading, timing, GDS projection |
| `specs.py` | the algorithm pairs and their queries |
| `metrics.py` | comparators per output kind, ARI, NMI, fingerprints |
| `oracle.py` | NetworkX reference values and modularity |
| `run.py` | the sweep, writes results JSON |
| `report.py` | renders markdown from results JSON |
| `probe/probe_module.cpp` | one procedure per phase of a procedure's work |
| `probe/probe_py.py` | the same procedures in Python, to price the Python API |
| `probe/decompose.py` | runs the probe against Cypher and real procedures |
| `kernel_bench/jaccard_bench.cpp` | all-pairs Jaccard variants with counted allocations |
