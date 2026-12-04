# PRD: Cross-region high availability

Status: Draft

Summary: group HA data instances into regions, designate one primary region, and let the coordinator keep the main and
all synchronous replication inside it while replicating asynchronously to the other regions.

## Problem Statement

A Memgraph HA cluster today has no notion of where its data instances live. Operators who spread instances across
regions must pick a replication mode per instance by hand, failover may promote an instance in a remote region, and
SYNC/STRICT_SYNC replication to a remote region puts cross-region latency on every commit. There is no way to say
"this region is where the main lives; everything else is a disaster-recovery standby", and no single lever to move the
cluster to another region when a region is lost.

## Solution

Regions become first-class objects in the coordinator's Raft state. Operators add regions, assign data instances to
them, and designate a primary region. Once a primary region is set, the cluster runs in cross-region mode:

- Each instance keeps the replication mode it was registered with. Replicas inside the primary region replicate in that
  mode; replicas in other regions always replicate ASYNC, whatever their registered mode.
- The main always lives in the primary region. The coordinator's reconciliation loop converges the cluster towards
  that state: it bootstraps a main if there is none, fails over within the primary region, fails over into another
  region (which becomes the primary region) only when the whole primary region is down, and re-applies the effective
  replica modes whenever they drift.
- `SET '<region>' AS PRIMARY REGION` only writes the desired state to Raft. It is both the switch that turns a
  single-region cluster into a cross-region one and the manual disaster-recovery lever for moving to another region.

## User Stories

1. As an operator, I want to define the regions of my cluster explicitly, so that a misspelled region name is rejected
   instead of silently creating a new region.
2. As an operator, I want to register a data instance into a region, so that the coordinator knows where it lives.
3. As an operator, I want to fix or change an instance's region with UPDATE CONFIG, so that a misconfiguration does
   not force me to unregister and re-register the instance.
4. As an operator of an existing single-region cluster, I want to label my running instances with regions and then
   switch to cross-region mode without downtime, so that I can grow into a second region.
5. As an operator starting a new cross-region cluster, I want `SET '<region>' AS PRIMARY REGION` to be enough to get a
   main, so that I do not have to pick one by hand.
6. As an operator, I want replication to other regions to be asynchronous whatever mode an instance was registered
   with, so that commits never wait on cross-region latency.
7. As an operator, I want instances in the primary region to replicate in the mode I registered them with, so that I
   choose SYNC, STRICT_SYNC or ASYNC per instance exactly as in a single-region cluster.
8. As an operator, I want failover to promote an instance in the primary region whenever one is up, so that the
   cluster only leaves the primary region when it has to.
9. As an operator losing a whole region, I want the cluster to fail over into another region automatically, accepting
   possible loss of asynchronously replicated data, so that service recovers without my intervention.
10. As an operator, I want `SHOW REGION INFO` to list the regions, their instances, and which one is primary, so that I
    can verify the topology.
11. As an operator, I want to shrink back from two regions to one, so that I can decommission a region.
12. As an application developer, I want reads to be served only from the primary region when the operator asks for
    it, so that my reads avoid cross-region lag where possible.
13. As an operator, I want `SHOW INSTANCE` and `SHOW INSTANCES` to keep their current output, so that my existing
    tooling keeps working.
14. As an operator doing a rolling upgrade, I want existing clusters to behave exactly as before until I set a primary
    region, so that upgrading is safe.

## User-facing surface

### Queries (coordinator only)

| Query | Behavior |
|---|---|
| `ADD REGION 'eu-west'` | Adds a region. Error `REGION_EXISTS` if it already exists. |
| `DROP REGION 'eu-west'` | Drops a region. Rejected if the region does not exist (`NO_SUCH_REGION`), still has instances, or is the primary region. |
| `SET 'eu-west' AS PRIMARY REGION` | Sets the primary region. The region must exist and contain at least one instance. Setting the current primary region again is a no-op success. Only writes to Raft; the reconciliation loop does the rest. |
| `SHOW REGION INFO` | One row per region, sorted by name: `region` (string), `instances` (sorted list of instance names, may be empty), `is_primary_region` (bool). Forwarded to the leader. |
| `REGISTER INSTANCE i1 WITH CONFIG {..., "region": "eu-west"}` | Assigns the instance to a region. The region must exist (`NO_SUCH_REGION`). |
| `UPDATE CONFIG FOR INSTANCE i1 {"region": "us-east"}` | Changes an instance's region. `bolt_server` and `region` are both optional; at least one is required. `region` is rejected for coordinators. |

Region names are case-sensitive string literals of 1 to 128 characters from `[A-Za-z0-9_.-]`
(`INVALID_REGION_NAME` otherwise). All write queries go through the Raft leader and use the
existing coordinator privilege.

### Coordinator settings (Raft-replicated, `SET COORDINATOR SETTING`)

| Setting | Default | Meaning |
|---|---|---|
| `prefer_reading_from_primary_region` | `false` | When true, the routing table lists as readers only the replicas in the primary region (plus the main if `enabled_reads_on_main` is set). If that set is empty it falls back to all replicas. No effect while no primary region is set. |

### Unchanged

`SHOW INSTANCE` and `SHOW INSTANCES` output is unchanged.

## Cluster lifecycle

### Before a primary region is set

The cluster behaves exactly as HA does today. Regions can be added and dropped; instances may carry a region or not,
and regions are only labels. Instances register with an explicit replication mode (`AS ASYNC`, `AS STRICT_SYNC`, or the
SYNC default), as today. UPDATE CONFIG can add, change, or remove (`"region": null`) an instance's region.
`SET INSTANCE ... TO MAIN`, failover, and all other HA behavior are unchanged.

### The switch: the first `SET ... AS PRIMARY REGION`

- Every registered instance must have a region, otherwise the query fails with `INSTANCES_WITHOUT_REGION_EXIST`.
- The target region must contain at least one instance.
- The coordinator writes only `primary_region` to Raft. Registered replication modes are not changed.
- No RPCs are sent by the query itself. The reconciliation loop converges the cluster from the next cycle on.
- There is no way back to a cluster without a primary region.

Upgrading a running single-region cluster needs no downtime when the main is already in the chosen primary region: the
switch only downgrades replicas outside the primary region to ASYNC, and failover candidates, which are only
primary-region instances, keep their registered mode.

### After the switch (cross-region mode)

- REGISTER INSTANCE requires a region. The replication mode is named as before (`AS ASYNC`, `AS STRICT_SYNC`, or the
  SYNC default); it applies while the instance is in the primary region.
- `SET INSTANCE ... TO MAIN` is rejected.
- Unregistering the last instance of the primary region is rejected.
- Moving the last instance out of the primary region with UPDATE CONFIG is rejected.
- Removing an instance's region is rejected.
- Further `SET ... AS PRIMARY REGION` calls only write the new primary region to Raft.

### Shrinking to a single region

1. `SET 'eu' AS PRIMARY REGION`
2. Unregister every instance in `us`.
3. `DROP REGION 'us'`

The result is a cross-region cluster with one region, which behaves like a single-region cluster with every replica in
its registered mode.

## Desired state the reconciliation loop converges to

Once a primary region is set, the leader's reconciliation loop (the instance success/fail callbacks) enforces:

1. **Effective replica modes.** A replica in the primary region uses its registered mode; any other replica uses ASYNC.
   Raft stores the registered mode; the coordinator applies the region rule whenever it puts a replica's info into an
   RPC.
2. **Bootstrap.** If there is no current main, the most up-to-date alive instance in the primary region is promoted.
3. **Main placement.** If the operator sets another primary region while the main is alive outside it, the main is
   moved into the primary region without losing acknowledged commits. The design of this planned move is deferred.
4. **Crash failover.** While any primary-region instance is up (passes the health check), candidates are only
   primary-region instances, with `sync_failover_only` and `max_failover_replica_lag` applied as today. If none of them
   can be promoted the cluster waits without a writable main. Only when every primary-region instance is down does the
   leader fail over into another region: candidates are the alive instances of all other regions, `sync_failover_only`
   is ignored (they replicate ASYNC), `max_failover_replica_lag` still applies, and the most up-to-date one is
   promoted. The same Raft entry sets the primary region to the new main's region. Data loss within the lag limit is
   accepted. The old main is fenced by the existing mechanism (new main UUID in Raft, promotion, demotion of the old
   main on its next ping; replicas reject the old UUID).
5. **Mode convergence.** The main reports the mode of each registered replica in its `StateCheckRpc` response. If any
   reported mode differs from the effective mode, the loop re-sends `PromoteToMainRpc` to the current main with the
   same main UUID and the full effective replica list. Re-promotion tears down all replica clients under the
   replication-state lock and keeps writing disabled until every replica is re-registered, so no commit observes a
   partial mode change. A replica that is simply missing on the main is still added with `RegisterReplicaOnMainRpc`
   using its effective mode.

## Implementation Decisions

**`DataInstanceConfig`.** Gains `std::optional<std::string> region`, next to the other operator-supplied settings that
REGISTER sets and UPDATE CONFIG edits. Serialized to JSON only when set; a missing key reads back as `nullopt`.

**`ReplicationClientInfo::replication_mode`.** Stays a concrete `ReplicationMode` and always holds the registered mode;
no write rewrites it. One function derives the effective replica info (the registered mode in the primary region,
ASYNC elsewhere) and is used wherever a replica's info goes into an RPC: the replica list of `PromoteToMainRpc`,
`RegisterReplicaOnMainRpc` and `DemoteMainToReplicaRpc`. The registration-time SYNC/STRICT_SYNC mixing check works on
registered modes; the region rule only turns modes into ASYNC, so effective modes never mix SYNC and STRICT_SYNC.

**RPC versioning.** The data-instance RPCs keep their payloads, since they always carry a concrete mode.
`StateCheckRpc`'s `InstanceState` gets a new version reporting each registered replica's mode. The
coordinator-to-coordinator forwards `RegisterInstanceRpc` (data instance config with region), `UpdateConfigRpc`
(optional bolt endpoint and optional region), `UnregisterInstanceRpc` and `SetInstanceToMainRpc` get a new version whose
response carries the leader's exact status. All
slices ship together, so each RPC is bumped at most once relative to master; a later slice that changes an already
bumped RPC edits that new version instead of adding another.

**`CoordinatorClusterState` / delta.** Gains the set of regions, `std::optional<std::string> primary_region` and
`prefer_reading_from_primary_region`, threaded through the delta, `DoAction`, equality, JSON, the state-machine
serialization, and the Raft-state getters. Defaults when absent from older logs: no regions, no primary region, false.

**Leader-side validation.** Unregistering and region changes are validated against the primary-region invariants on
the leader before appending.

**Routing.** `CreateRoutingTable` filters readers to the primary region when `prefer_reading_from_primary_region` is
true and a primary region is set, falling back to all replicas when the filtered set is empty.

**ISSU.** Coordinators are upgraded before data instances. Old coordinators are not expected to replay log entries
written by new ones.

## Testing Decisions

- Unit: cluster-state JSON round-trip with and without the new fields (including logs written before this feature);
  RPC `Upgrade`/`Downgrade` of the bumped forwards. Effective modes are covered end to end (`SHOW REPLICAS` on the
  main), since the derivation is internal to the coordinator.
- Coordinator: query validation errors (`NO_SUCH_REGION`, `REGION_EXISTS`, `INSTANCES_WITHOUT_REGION_EXIST`, dropping
  primary/non-empty region, last-instance rules, REGISTER without a region after the switch, SET INSTANCE TO MAIN after
  the switch).
- E2E HA: upgrade path (label running cluster, switch while the main is already in the primary region, modes converge
  without failover, writes keep working); fresh bootstrap via SET PRIMARY REGION; crash failover stays inside the
  primary region while any of its instances is up; automatic failover into another region, which becomes the primary
  region, when the whole primary region is down; registered STRICT_SYNC/SYNC/ASYNC modes kept inside the primary region and ASYNC outside;
  `prefer_reading_from_primary_region` routing and fallback; `SHOW REGION INFO` output.
- New coordinator settings must be registered in the e2e configuration checks.

## Out of Scope

- Client-region-aware read routing (reads preferring the client's own region).
- Converting a cross-region cluster back to one without a primary region.
- Moving the main after an operator changes the primary region (needs a lossless planned failover; designed later).
