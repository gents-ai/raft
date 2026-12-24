# `gents/raft`

Formally verified, **pure-WASM Multi-Raft consensus and coordination pack** for Gents & DefraDB — zero native daemons, zero sidecars, zero `tokio`.

Install the `gents/raft` pack on any P2P-enabled Gents nodes and Gents's `PackActorSupervisor` launches `raft_actor.afb` (`wasm32-wasip1`, sealed manifold) in-process inside Wasmtime + `nuclei`:

- **Crash-durable local WAL (`x/pack/gents/raft_actor/`)**: HardState, log entries, and snapshots commit atomically in a single `RegolithStore` `Immediate` transaction (`kv_batch`) before any network RPC leaves the node.
- **DID-verified P2P RPC streams**: rides DefraDB's multiplexed `defra-pinc` protocols (`/gents/pack-stream/1` Control and `/gents/pack-stream-bulk/1` Bulk) via Gents's `PackStreamRouter` (`resolve_peer_identity`) with strict anti-spoofing verification (`verified_from_did == envelope.from_did == msg.sender_did()`).
- **Pack-scoped `actor_calls` RPC & native DefraDB views**: foreground `raft` writes route directly to `raft_actor` via Gents's sibling `actor_calls` seam (`accept_calls: true`, host-verified `caller_did`, zero `RaftCommand` churn in DefraDB), while `raft_actor` projects `RaftPeer`, `RaftGroupStatus`, `RaftGroupConfig`, `RaftCollectionView`, `RaftDocumentView`, `RaftKvView`, `RaftLeaseView`, `RaftTaskView`, and `RaftCheckpoint`.
- **Model-first verification**: Lean 4 (`v4.18.0`, zero Mathlib, zero `sorry`), TLA+ (non-vacuous Green/Red TLC configs incl. `ReadIndexSafety` & live Rust **TLA+ Trace Validation** via `RaftTrace.tla`), Rust Lean conformance & structural rules (enforcing zero `tokio` and zero native runtime dependencies), **16** `etcd-io/raft` & Ongaro edge-case tests, **15,000-step** adversarial wire fuzzer + 5-node `CoordSM` chaos, **141-seed** WGL linearizability chaos suite, Jepsen Maelstrom (`lin-kv` Knossos + `txn-rw-register` Elle `--consistency-models strict-serializable`), and native Gents `eval_definitions` (`pack/cases/*.json`).

## Raft document collections

Each group can maintain small, named collections with an immutable schema.
The leader orders conditional replacements and deletes. A quorum read waits
for the local state machine to apply through the confirmed read index.
Each replica also projects schemas and documents to local DefraDB views.

See the [working example and limits](pack/README.md#document-collections)
and [tool arguments](pack/plugins/raft/TOOL.md#raft-backed-documents).
Run the same build on every member. The document actor uses `raft/rpc/2`
to keep older replicas from silently discarding collections on snapshot restore.

## Workspace Layout

| Path | Role |
| --- | --- |
| `proofs/DefraRaft/` | Lean 4 proofs (`Decisions`, `Raft`, `Coordination`, `Recovery/Checkpoints`) adopting Gents's downstream proof convention (`gents#4650`) |
| `proofs/tla/` | `RaftSafety.tla`, `RaftTrace.tla` (live Rust trace validation), `RaftReconfig.tla` (incl. Ongaro 2015 split-brain check), `ReadIndexSafety.tla` (Ongaro §6.4), `CoordinationSafety.tla`, `DocumentSafety.tla`, `RecoverySafety.tla` + Green/Red TLC configs |
| `crates/defra-raft-core` | Pure, zero-IO, `wasm32-wasip1`-ready Multi-Raft state machine, chunked SHA-256 snapshot transfer, bounded `AppendEntries` batching, `request_id` dedup, monotonic leader clocks, coordination SM (schema-bound document collections, `KV/CAS`, fenced leases, durable task queue, barriers, quorum votes), and DAG checkpoint recovery |
| `crates/defra-raft-conformance` | 1:1 Lean -> Rust conformance harness + schema/TLA freshness + zero-`tokio` dependency checks |
| `pack/plugins/raft/` | Stateless `etcdctl`-style agent CLI/tool WASM plugin (`raft.afb`, `{argv, options}` / `tools.raft.*`) + pack tests (`tests/*.json`) |
| `crates/raft-actor/` | Persistent `wasm32-wasip1` Multi-Raft background actor (`pack/plugins/raft_actor.afb`, sealed manifold) speaking Gents's `gents::host_call` seam |
| `pack/cases/` | Native Gents `eval_definitions` sidecars (`cluster_kv_cas.json`, `fenced_lease_and_queue.json`, `checkpoint_recovery_lineage.json`) asserting committed documents and behavior |

## Try a shared compute handoff

Can a second worker finish a test when the sender goes away and the queue
elects a new leader? From the repository root, run this with stable Rust.

```sh
cargo test --locked --manifest-path crates/raft-actor/Cargo.toml shared_compute -- --nocapture
```

The [demo](crates/raft-actor/shared_compute.rs) uses the native Raft actor
with three in-memory voters, simulated transport and a simulated clock.
Two local child processes run the same real Rust test. Cargo fetches the
locked dependencies on the first run. No Gents installation is required.

1. The sender enqueues a test name and binary digest. A claims it and
   runs the test. A sends its result to the isolated leader, which cannot
   commit it.
2. The new leader respects A's claim through the last step before expiry.
   A's acknowledgement at expiry fails even before B claims the task.
3. B claims the task and runs the same test. Try A's late result, B with
   A's token and A with B's token. Only B with its own token succeeds.
4. Reconnect the old leader and force a second election. Retrying B's
   acknowledgement with the same request ID returns the original commit
   index and outcome. A new request ID gets `already_terminal`.

Look for `All three replicas agree on B's result.` and one passing test.
Both executions ran. The queue selected one result. A separate system
publishing an artifact or performing a side effect must enforce the same
decision at publication time.

This is the optional shared board for a pool with an available majority.
Helpers still decide capacity locally. A sender that owns placement can
use the direct path independently. Source transfer, shared caches and
real network transport are outside this test. The harness supplies caller
identities and a shared simulated clock. It does not model clock skew.

## Usage (`script` JS API)

```js
await tools.raft.cluster.create("amygdala-jobs", {
  request_id: "create-amygdala-jobs",
});
await tools.raft.queue.enqueue("amygdala-jobs", "amygdala", "job-001", {
  request_id: "enq-job-001",
  payload: JSON.stringify({ pipeline: "summarize", doc: "mem-42" }),
});
const claimed = await tools.raft.queue.claim("amygdala-jobs", "amygdala", {
  request_id: "claim-1",
  ttl_ticks: 30_000,
});
await tools.raft.queue.ack("amygdala-jobs", "job-001", {
  request_id: "ack-1",
  fencing_token: claimed.output.fencing_token,
  result: "{\"ok\":true}",
});
```

## Verification

Build the pack with `make pack-build` from a source checkout. Gents compiles
the foreground tool in `pack/plugins/raft/` and writes the generated
`pack/plugins/raft.afb` as part of that build. Install the resulting archive
or the pack from the registry.

```bash
make verify      # Lean, TLA+, workspace and actor tests, WASM actor build
make maelstrom   # Runs Jepsen Maelstrom lin-kv (Knossos linearizable) and txn-rw-register (Elle strict-serializable) under 3-node & 5-node --nemesis partition chaos
make actor-build # Compiles crates/raft-actor -> pack/plugins/raft_actor.afb (wasm32-wasip1, LTO-stripped)
make pack-build  # Builds, verifies, checks, and tests the gents/raft pack archive
```

Raft proof and Rust checks run independently of the Gents CLI build. Pack CI
uses the revision in `.github/gents-cli-revision` and caches the CLI by
revision and runner architecture. To qualify a new Gents branch, dispatch
the workflow with `gents_ref`. After it passes, update the checked-in
revision to the SHA printed by the resolve job. A run on `main` with the new
pin seeds the cache for subsequent PRs. A merge to `main` builds and tests
but does not publish. To publish the pinned build, push a tag matching the
archive version exactly (`v<version>`) or select `publish_pack` in a manual
run on `main` with `gents_ref` empty. A branch override is qualification-only.
Publication requires proof and pack installation checks, the registry token
and an unpublished version. Use a tag for a GitHub release: only a successful
registry publish can create one. Existing assets are never replaced. If the
release step fails, retry that step with the original artifact rather than
rebuilding or publishing the same version again.
