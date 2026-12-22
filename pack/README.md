# `gents/raft` Pack

Pure-WASM Afterburner (`.afb`) Gents pack delivering ad hoc Multi-Raft consensus clusters, `etcdctl`-style coordination primitives (`KV/CAS`, fenced leases, durable task queues, swarm barriers, quorum votes), and DAG-anchored checkpoint recovery — with zero native daemons and zero `tokio`.

## Install

Install into a running Gents node directly from the pack registry (`https://registry.dev.gents.xyz`):

```sh
gents config pack install raft --graphql http://127.0.0.1:9191/api/v0/graphql --grant-authority
```

## Architecture

Installing `gents/raft` on any P2P-enabled Gents nodes starts the `raft_actor` background WASM actor automatically under `PackActorSupervisor`:
- **Crash-durable WAL/HardState KV**: atomic single-transaction `kv_batch` under `x/pack/gents/raft_actor/` on DefraDB's `RegolithStore` (`Immediate` durability).
- **DID-verified P2P RPCs**: multiplexed over `/gents/pack-stream/1` and `/gents/pack-stream-bulk/1` (`protocol: "raft/rpc/2"`) via Gents's `PackStreamRouter` (`resolve_peer_identity`).
- **Sibling `actor_calls` RPC & document views**: foreground `raft` tool writes invoke `raft_actor` synchronously over Gents's pack-scoped `actor_calls` seam (carrying host-verified `caller_did`, zero `RaftCommand` documents in DefraDB), while `raft_actor` projects `RaftPeer`, `RaftGroupStatus`, `RaftGroupConfig`, `RaftCollectionView`, `RaftDocumentView`, `RaftKvView`, `RaftLeaseView`, `RaftTaskView`, and `RaftCheckpoint` for read queries.

## Usage

Invoke via `{argv, options}` or Gents `script` JS API (`tools.raft.<noun>.<verb>(...)`). Every write requires a unique `options.request_id` for idempotent retries:

```js
await tools.raft.cluster.create("swarm-a", {
  request_id: "create-swarm-a",
});
await tools.raft.kv.cas("swarm-a", "release", "v1", {
  request_id: "cas-release-1",
  expected_version: 0,
});
await tools.raft.queue.enqueue("amygdala-jobs", "amygdala", "job-1", {
  request_id: "enq-job-1",
  payload: "{\"pipeline\":\"summarize\"}",
});
await tools.raft.recovery.inspect("amygdala-jobs");
```

## Document collections

On the leader of an existing group, create a directory and assign a role.
A second client can change the assignment only with the version it observed.

```js
const group = "directory";
const roles = "Roles";
const created = await tools.raft.collection.create(group, roles, {
  request_id: "schema-1", schema: {host: "String!", tags: "[String]"}
});
if (created.output?.outcome !== "applied") throw Error(JSON.stringify(created));
const write = await tools.raft.doc.put(group, roles, "archive", {
  request_id: "assign-1", expected_version: 0, body: {host: "west", tags: []}
});
if (write.output?.outcome !== "applied") throw Error(JSON.stringify(write));
const read = await tools.raft.doc.get(group, roles, "archive");
if (!read.document || read.document.deleted) throw Error(JSON.stringify(read));
const move = await tools.raft.doc.put(group, roles, "archive", {
  request_id: "assign-2", expected_version: read.document.version, body: {host: "north"}
});
if (move.output?.outcome !== "applied") throw Error(JSON.stringify(move));
```

- Each group owns independent schemas, IDs and request receipts. The actor
  checks schema and version at apply time. A committed command can be rejected.
  Use the document version for conditional writes, even if the group has advanced.
- Default reads require a leader with a quorum. A local read can lag.
  List pages include tombstones and each page has its own read point.
  A timed-out write may still commit. See the [retry rules](plugins/raft/TOOL.md#raft-backed-documents).
- Each group supports 32 collections, 128 distinct document IDs over its
  lifetime and 128 KiB of collection state including space reserved for deletes.
  Tombstones keep their version through snapshots and prevent delayed creates.
  There is no collection drop, schema migration or tombstone reclamation.
- Use trusted members and restrict access to the tool. The authenticated caller
  scopes retry receipts. Anyone allowed to invoke the tool can change documents.
  There is no per-document access policy here.

### Inspecting a replica

`RaftCollectionView` contains the field declarations. Filter `RaftDocumentView`
by `group_id`, `collection` and `document_id`. Parse `body_json` for a live
document. This string preserves empty lists through the Gents GraphQL renderer.
A tombstone has `deleted = true` and a null body. The actor retries failed
projections independently of commitment. Use `doc get` for a decision requiring
quorum confirmation. Writing a Defra view directly does not submit a command.

Core checkpoint reconciliation preserves unambiguous collections and withholds
conflicting names. If the union exceeds the group budget, only collections
identical on both branches survive. Conflict markers persist outside the live
collection budget. The actor has no operator command to reconcile forks or
clear markers. Treat a conflict as requiring offline recovery from the source
checkpoints.

### Watching a document

Subscribe on each replica through the normal Defra GraphQL stream. Arm the
subscription before querying the same selection for a snapshot. Repeat on
reconnect. A Raft delete updates the same row with `deleted = true`, so leave
that field out of the filter when watching withdrawals.

```graphql
subscription {
  RaftDocumentView(filter: {
    group_id: {_eq: "directory"}, collection: {_eq: "Roles"}, document_id: {_eq: "archive"}
  }) {
    _docID version deleted body_json updated_at_index
  }
}
```

The actor publishes changes after local application of a majority-committed
entry. A follower can lag. `RaftGroupStatus.last_log_index` includes uncommitted
proposals. Only `commit_index` and `applied_index` describe the committed and
locally applied prefixes. These status projections can lag the event.

An event may arrive before the client receives its write reply. Losing the
reply leaves the outcome unknown. A later election may still commit the entry.
An exact retry returns the retained receipt without republishing the document.
Views can coalesce updates during catch-up or repeat a version on recovery.
Use the highest observed version as a lower bound and re-read through the
leader for decisions. Direct edits to a view can also produce Defra events.

### Watching consensus

Each replica updates one local `RaftGroupStatus` row per group. Use the same
Defra subscription API to monitor consensus even while writes cannot commit.
For example, subscribe to a local leader stepping down on failed CheckQuorum.

```graphql
subscription {
  RaftGroupStatus(filter: {
    group_id: {_eq: "directory"}, quorum_lost: {_eq: true}
  }) {
    self_did term role leader_did quorum_losses
    last_log_index commit_index applied_index snapshot_index
  }
}
```

Remove the `quorum_lost` filter to watch all progress. Several fields can
change together. Flags compare consecutive published samples at one replica.

| Filter | Meaning |
| --- | --- |
| `role_changed`, `term_changed`, `leader_changed` | Local election state changed. An empty leader DID means the replica knows no leader. |
| `quorum_lost` | The local leader failed CheckQuorum. `quorum_losses` counts these stepdowns since actor startup. |
| `membership_changed` | Voters, learners or `membership_pending` changed. Pending membership can roll back. |
| `log_changed` | The log tail index changed. It can decrease during conflict repair. |
| `commit_advanced`, `applied_advanced`, `snapshot_advanced` | The corresponding index increased. |
| `halted` | The local group stopped. Treat its frozen role and indexes as historical. |

The actor publishes election, membership and halt changes promptly. It
coalesces ordinary progress over one second and skips unchanged samples.
A failed projection retries on ticks. Snapshots establish a baseline on
startup or reconnect. A flag in a queried row describes the last update
and may still be true long after it happened. Avoid replaying it as a fresh
incident. There is no ordering guarantee between status and document streams.
A leader observation alone cannot establish a quorum for a new decision.

A Gents WASM actor can declare `"watch_collections": ["RaftGroupStatus"]`
under `actor` and include the collection in `data.collections` with query
access. RC8 requires the consumer pack to declare the matching SDL too.
On `CollectionChanged`, query the current row for the group and reconcile
against the last sample. The wake-up carries a collection name. Changes can
coalesce or be missed, so refresh on startup and periodically. For a quorum
alert, track the counter per replica and account for resets on restart.

### Bootstrap and recovery

Submit the same explicit, nonempty voter DID list and peer address map on
each intended voter. Discovery supplies addresses only. An existing group
rejects a mismatched voter set, pending membership, learners or a halt.
Creation acknowledges local initialization. Confirm the membership on every
replica and complete a quorum read before advertising readiness. Keep the
views local to each replica. Give the operator exclusive use of the tool.

On a halt, stop directing work to that replica, preserve its home, correct the
storage issue and restart its actor. Check its identity, membership, progress
and a fresh quorum read before returning it to service. Never rebootstrap a
missing group automatically. A retry from a different principal has a
different receipt scope. Reconcile the full document and version first.
