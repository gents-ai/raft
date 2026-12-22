// Compiled only inside the native actor test harness.
mod shared_compute {
    use super::{json, SimCluster, Value};
    use defra_raft_core::node::sha256_hex;
    use std::process::Command;

    const GROUP: &str = "builds";
    const TASK: &str = "test-1";
    const LEASE_MS: u64 = 10_000;
    const TEST: &str = "tests::lease_and_task_queue_fencing_across_cluster";
    const A: &str = "did:key:worker-a";
    const B: &str = "did:key:worker-b";

    fn submit(c: &mut SimCluster, caller: &str, id: &str, cmd: Value) -> Value {
        let leader = c.leader(GROUP).expect("reachable leader");
        let call = c.submit_cmd(leader, GROUP, id, caller, cmd);
        for _ in 0..80 {
            c.drive(1);
            if c.hosts[leader].call_replies.contains_key(&call) {
                let reply = c.call_ok(leader, &call);
                assert_eq!(reply["request_id"], id);
                assert_eq!(reply["status"], "committed");
                return reply["output"].clone();
            }
        }
        panic!("no response for {id}");
    }

    fn claim(c: &mut SimCluster, worker: &str, id: &str) -> Value {
        submit(
            c,
            worker,
            id,
            json!({
                "op": "task_claim", "queue": "ci", "worker_did": "",
                "ttl_ticks": LEASE_MS, "now_tick": 0
            }),
        )
    }

    // A fixed test in this binary is the only executable input. Never interpret
    // the contents of the queue as a command or an executable path.
    fn run(worker: &str, claim: &Value, payload: &str) -> Value {
        assert_eq!(claim["outcome"], "claimed");
        assert_eq!(claim["task_id"], TASK);
        assert_eq!(claim["payload"], payload);
        let output = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", TEST, "--format", "pretty"])
            .output()
            .unwrap();
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert!(
            output.status.success(),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(stdout.contains("1 passed; 0 failed"), "{stdout}");
        let token = claim["fencing_token"].as_u64().unwrap();
        println!("{worker} passed {TEST} with token {token}");
        json!({
            "op": "task_ack", "task_id": TASK, "worker_did": "", "fencing_token": token,
            "result": json!({
                "worker": worker, "attempt": claim["attempts"], "stdout_sha256": sha256_hex(stdout.as_bytes())
            }).to_string()
        })
    }

    #[test]
    fn handoff_after_election() {
        let mut c = SimCluster::new(3);
        c.create_group(GROUP);
        let first = c.wait_leader(GROUP);
        let binary = std::fs::read(std::env::current_exe().unwrap()).unwrap();
        let payload = json!({"binary_sha256": sha256_hex(&binary), "test": TEST}).to_string();
        let ticket = submit(
            &mut c,
            "did:key:sender",
            "enqueue",
            json!({
                "op": "task_enqueue", "queue": "ci", "task_id": TASK, "payload": payload
            }),
        );
        assert_eq!(ticket["outcome"], "enqueued");

        let a = claim(&mut c, A, "claim-a");
        assert_eq!(a["attempts"], 1);
        let delayed = run(A, &a, &payload);
        c.isolated.insert(first);
        let next = c.wait_leader(GROUP);
        assert_ne!(first, next);
        assert_eq!(claim(&mut c, B, "too-early")["outcome"], "empty");
        println!("Leader {first} -> {next}. The first lease still holds.");

        // Advance the simulated actor clock without sleeping or renewing A.
        let expiry = a["expires_at_tick"].as_u64().unwrap();
        let now = c.step * SimCluster::STEP_MS;
        assert!(expiry > now && expiry <= now + LEASE_MS);
        c.drive((expiry - now).div_ceil(SimCluster::STEP_MS));
        let b = claim(&mut c, B, "claim-b");
        assert_eq!(b["attempts"], 2);
        assert!(b["fencing_token"].as_u64().unwrap() > a["fencing_token"].as_u64().unwrap());
        let current = run(B, &b, &payload);

        // Deliver the expired worker's result first. A committed command can
        // still have a rejected application outcome.
        let late = submit(&mut c, A, "late", delayed);
        assert_eq!(late["outcome"], "stale_token");
        // Check the token independently of the caller identity.
        let mut wrong_token = current.clone();
        wrong_token["fencing_token"] = a["fencing_token"].clone();
        assert_eq!(
            submit(&mut c, B, "wrong-token", wrong_token)["outcome"],
            "stale_token"
        );
        let done = submit(&mut c, B, "done", current.clone());
        assert_eq!(done["outcome"], "acked");
        assert_eq!(submit(&mut c, B, "done", current.clone()), done);
        println!("A rejected as stale. B accepted. Replaying B returned the same outcome.");

        c.isolated.remove(&first);
        for _ in 0..80 {
            c.drive(1);
            if c.hosts.iter().all(|host| {
                let Some(rows) = host.docs.get("RaftTaskView") else {
                    return false;
                };
                let [task] = rows.as_slice() else {
                    return false;
                };
                task["task_id"] == TASK
                    && task["status"] == "completed"
                    && task["attempts"] == 2
                    && task["fencing_token"] == b["fencing_token"]
                    && task["result"] == current["result"]
            }) {
                println!("All three replicas agree on B's result.");
                return;
            }
        }
        panic!("the three task views did not converge");
    }
}
