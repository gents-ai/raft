fn status_row(c: &SimCluster, i: usize) -> &Map<String, Value> {
    let rows = &c.hosts[i].docs["RaftGroupStatus"];
    assert_eq!(rows.len(), 1);
    &rows[0]
}

#[test]
fn status_distinguishes_a_local_quorum_loss_from_a_peer_election() {
    let mut c = SimCluster::new(3);
    c.create_group("roles");
    let leader = c.wait_leader("roles");
    let id = status_row(&c, leader)["_docID"].clone();
    c.drive(40);
    c.hosts[leader].reset_counters();
    c.drive(40);
    assert_eq!(
        c.hosts[leader].doc_mutates, 0,
        "idle heartbeat rewrote status"
    );
    c.isolated.insert(leader);
    for _ in 0..80 {
        c.drive(1);
        if status_row(&c, leader)["quorum_lost"] == true {
            break;
        }
    }
    let row = status_row(&c, leader);
    assert_eq!(row["_docID"], id);
    assert_eq!(row["role"], "follower");
    assert_eq!(row["quorum_losses"], 1);
    for field in ["role_changed", "leader_changed", "quorum_lost"] {
        assert_eq!(row[field], true, "{field}");
    }
    let next = c.wait_leader("roles");
    assert_eq!(status_row(&c, next)["quorum_losses"], 0);
    c.drive(60);
    assert_eq!(status_row(&c, leader)["quorum_lost"], false);
    assert_eq!(status_row(&c, leader)["quorum_losses"], 1);
}

#[test]
fn status_tracks_pending_and_committed_membership() {
    let mut c = SimCluster::new(3);
    c.create_group("roles");
    let leader = c.wait_leader("roles");
    c.drive(30);
    let id = c.submit_cmd(
        leader,
        "roles",
        "invite",
        "did:key:op",
        json!({"op":"conf_change","action":"add_learner","target_did":"did:key:learner"}),
    );
    let pending = status_row(&c, leader);
    assert_eq!(pending["membership_changed"], true);
    assert_eq!(pending["membership_pending"], true);
    assert_eq!(pending["log_changed"], true);
    assert_eq!(pending["commit_advanced"], false);
    c.drive(10);
    assert_eq!(c.call_ok(leader, &id)["status"], "committed");
    let committed = status_row(&c, leader);
    assert_eq!(committed["membership_pending"], false);
    assert_eq!(committed["membership_changed"], true);
    assert_eq!(committed["commit_advanced"], true);
    assert_eq!(committed["applied_advanced"], true);
    assert_eq!(committed["learners_json"], r#"["did:key:learner"]"#);
}

#[test]
fn status_retries_coalesced_progress_and_freezes_on_wal_failure() {
    let (mut c, leader) = documents_cluster();
    c.drive(30);
    let before = status_row(&c, leader).clone();
    c.hosts[leader].fail_status = true;
    let receipt = doc_call(&mut c, leader, "alpha", put_host("alpha", 0));
    c.drive(30);
    assert_eq!(status_row(&c, leader), &before);
    c.hosts[leader].fail_status = false;
    c.drive(30);
    let applied = status_row(&c, leader);
    assert_eq!(applied["applied_index"], receipt["index"]);
    assert_eq!(applied["commit_advanced"], true);
    assert_eq!(applied["applied_advanced"], true);
    c.hosts[leader].fail_wal = true;
    c.submit_cmd(leader, "fleet", "beta", "did:key:op", put_host("beta", 0));
    let stopped = status_row(&c, leader);
    assert_eq!(stopped["halted"], true);
    assert_eq!(stopped["last_log_index"], receipt["index"]);
    assert_eq!(stopped["log_changed"], false);
    assert_eq!(stopped["quorum_lost"], false);
}

#[test]
fn failed_initial_status_does_not_hide_an_immediate_halt() {
    let mut c = SimCluster::new(1);
    c.hosts[0].fail_status = true;
    c.create_group("roles");
    c.hosts[0].fail_wal = true;
    c.drive(60);
    c.hosts[0].fail_status = false;
    c.drive(30);
    let row = status_row(&c, 0);
    assert_eq!(row["halted"], true);
    assert_eq!(row["last_log_index"], 0);
    assert_eq!(row["commit_index"], 0);
    assert_eq!(row["quorum_lost"], false);
}

#[test]
fn discovery_does_not_grant_votes_or_override_existing_membership() {
    let mut c = SimCluster::new(3);
    for voters in [
        Value::Null,
        json!([]),
        json!([""]),
        json!([1]),
        json!(["a", "a"]),
    ] {
        let id = c.submit_cmd(
            0,
            "roles",
            "bad",
            "did:key:op",
            json!({"op":"cluster_create","voters":voters}),
        );
        assert!(c.call_reply(0, &id).is_err());
    }
    assert!(!c.hosts[0].docs.contains_key("RaftGroupStatus"));
    c.create_group("roles");
    let id = c.submit_cmd(
        0,
        "roles",
        "different",
        "did:key:op",
        json!({"op":"cluster_create","voters":[c.dids[0]]}),
    );
    assert!(c.call_reply(0, &id).is_err());
    let id = c.submit_cmd(
        0,
        "roles",
        "same",
        "did:key:op",
        json!({"op":"cluster_create","voters":[c.dids[2],c.dids[0],c.dids[1]]}),
    );
    assert_eq!(c.call_ok(0, &id)["already_exists"], true);
}
