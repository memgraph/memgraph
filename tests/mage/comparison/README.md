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
