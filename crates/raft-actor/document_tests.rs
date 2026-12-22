fn doc_call(c: &mut SimCluster, node: usize, rid: &str, cmd: Value) -> Value {
    let call = c.submit_cmd(node, "fleet", rid, "did:key:op", cmd);
    c.drive(10);
    c.call_ok(node, &call).clone()
}

fn documents_cluster() -> (SimCluster, usize) {
    let mut c = SimCluster::new(3);
    c.create_group("fleet");
    let leader = c.wait_leader("fleet");
    c.drive(10);
    let schema = doc_call(
        &mut c,
        leader,
        "schema",
        json!({"op":"collection_create","collection":"Hosts","schema":{"name":"String!"}}),
    );
    assert_eq!(schema["output"]["outcome"], "applied");
    (c, leader)
}

fn put_host(id: &str, version: u64) -> Value {
    json!({"op":"doc_put","collection":"Hosts","id":id,"expected_version":version,"body":{"name":id}})
}

#[test]
fn document_quorum_reads_ignore_projections_and_fail_without_quorum() {
    let (mut c, l) = documents_cluster();
    doc_call(&mut c, l, "put", put_host("alpha", 0));
    let get = json!({"op":"doc_get","collection":"Hosts","id":"alpha"});
    c.hosts[l].docs.get_mut("RaftDocumentView").unwrap()[0]
        .insert("body_json".into(), json!(r#"{"name":"wrong"}"#));
    let r = doc_call(&mut c, l, "read", get.clone());
    assert_eq!(r["document"]["body"]["name"], "alpha");
    assert_eq!(r["consistency"], "quorum");
    assert!(r["applied_index"].as_u64().unwrap() >= r["read_index"].as_u64().unwrap());
    let follower = (l + 1) % 3;
    let id = c.submit_cmd(follower, "fleet", "read", "did:key:op", get.clone());
    assert!(c.call_reply(follower, &id).is_err());
    c.isolated.insert(l);
    let id = c.submit_cmd(l, "fleet", "isolated", "did:key:op", get);
    assert!(!c.hosts[l].call_replies.contains_key(&id));
    c.drive(110);
    assert!(c.call_reply(l, &id).is_err());
    let r = doc_call(
        &mut c,
        follower,
        "local",
        json!({"op":"doc_get","collection":"Hosts","id":"alpha","consistency":"local"}),
    );
    assert_eq!(r["document"]["body"]["name"], "alpha");
    assert!(r.get("read_index").is_none());
}

#[test]
fn document_receipts_and_sorted_pages_retain_deletes() {
    let (mut c, l) = documents_cluster();
    let r = doc_call(&mut c, l, "put", put_host("z", 0));
    let duplicate = doc_call(&mut c, l, "put", put_host("z", 0));
    assert_eq!(r["output"], duplicate["output"]);
    let a = doc_call(&mut c, l, "create", put_host("a", 0));
    let v = a["output"]["version"].as_u64().unwrap();
    let deleted = doc_call(
        &mut c,
        l,
        "delete",
        json!({"op":"doc_delete","collection":"Hosts","id":"a","expected_version":v}),
    );
    let mut list = json!({"op":"doc_list","collection":"Hosts","limit":1});
    let page = doc_call(&mut c, l, "first", list.clone());
    assert_eq!(page["next_after"], "a");
    assert_eq!(page["documents"][0]["deleted"], true);
    list["after"] = page["next_after"].clone();
    let page = doc_call(&mut c, l, "second", list);
    assert_eq!(page["next_after"], Value::Null);
    assert_eq!(page["documents"][0]["id"], "z");
    let stale = doc_call(&mut c, l, "stale", put_host("a", 0));
    assert_eq!(stale["output"]["outcome"], "version_mismatch");
    let revive = doc_call(
        &mut c,
        l,
        "revive",
        put_host("a", deleted["output"]["version"].as_u64().unwrap()),
    );
    assert_eq!(revive["output"]["outcome"], "applied");
}

#[test]
fn document_snapshot_catchup_and_cold_boot_rebuild_both_views() {
    let (mut c, l) = documents_cluster();
    let tune = doc_call(
        &mut c,
        l,
        "tune",
        json!({"op":"group_tune","snapshot_threshold_entries":16,"snapshot_chunk_bytes":256}),
    );
    assert_eq!(tune["output"]["outcome"], "applied");
    let lagging = (l + 1) % 3;
    c.isolated.insert(lagging);
    let a = doc_call(&mut c, l, "create", put_host("a", 0));
    let deleted = doc_call(
        &mut c,
        l,
        "delete",
        json!({"op":"doc_delete","collection":"Hosts","id":"a","expected_version":a["output"]["version"]}),
    );
    for i in 0..14 {
        let id = format!("id/{i}");
        doc_call(&mut c, l, &id, put_host(&id, 0));
    }
    c.drive(25);
    let snapshot = status_row(&c, l)["snapshot_index"].as_u64().unwrap();
    assert!(snapshot > 0);
    assert_eq!(status_row(&c, lagging)["snapshot_index"], 0);
    c.isolated.remove(&lagging);
    c.drive(80);
    assert_eq!(status_row(&c, lagging)["snapshot_index"], snapshot);
    c.hosts[lagging].docs.clear();
    c.actors[lagging] = MultiRaftActor::boot(&mut c.hosts[lagging]).unwrap();
    c.drive(50);
    for node in 0..3 {
        let docs = &c.hosts[node].docs;
        assert_eq!(docs["RaftCollectionView"].len(), 1);
        assert_eq!(docs["RaftDocumentView"].len(), 15);
        let tomb = docs["RaftDocumentView"]
            .iter()
            .find(|d| d["document_id"] == "a")
            .unwrap();
        assert_eq!(tomb["deleted"], true);
        assert_eq!(tomb["version"], deleted["output"]["version"]);
    }
}

#[test]
fn failed_projection_retries_without_a_new_write_or_duplicate_rows() {
    let (mut c, l) = documents_cluster();
    c.hosts[l].fail_documents = true;
    let receipt = doc_call(&mut c, l, "put", put_host("a", 0));
    assert_eq!(receipt["output"]["outcome"], "applied");
    assert!(!c.hosts[l].docs.contains_key("RaftDocumentView"));
    c.hosts[l].fail_documents = false;
    c.drive(30);
    assert_eq!(c.hosts[l].docs["RaftDocumentView"].len(), 1);
    c.hosts[l].fail_documents = true;
    let v = receipt["output"]["version"].as_u64().unwrap();
    let updated = doc_call(&mut c, l, "update", put_host("a", v));
    c.hosts[l].fail_documents = false;
    c.drive(30);
    let rows = &c.hosts[l].docs["RaftDocumentView"];
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["version"], updated["output"]["version"]);
}

#[test]
fn two_groups_share_one_actor_but_isolate_schema_ids_and_receipts() {
    let (mut c, l) = documents_cluster();
    doc_call(&mut c, l, "put", put_host("node", 0));
    c.create_group("second");
    let other = c.wait_leader("second");
    c.drive(10);
    for (rid, cmd) in [
        (
            "schema",
            json!({"op":"collection_create","collection":"Hosts","schema":{"tags":"[String]!"}}),
        ),
        (
            "put",
            json!({"op":"doc_put","collection":"Hosts","id":"node","expected_version":0,"body":{"tags":[]}}),
        ),
    ] {
        let call = c.submit_cmd(other, "second", rid, "did:key:op", cmd);
        c.drive(10);
        assert_eq!(c.call_ok(other, &call)["output"]["outcome"], "applied");
    }
    for h in &c.hosts {
        let rows = &h.docs["RaftDocumentView"];
        assert_eq!(rows.len(), 2);
        for row in rows {
            let body: Value = serde_json::from_str(row["body_json"].as_str().unwrap()).unwrap();
            match row["group_id"].as_str().unwrap() {
                "second" => assert_eq!(body, json!({"tags":[]})),
                "fleet" => assert_eq!(body, json!({"name":"node"})),
                _ => panic!("unexpected group"),
            }
        }
    }
}

#[test]
fn outstanding_document_reads_are_bounded_per_group_and_expire() {
    let (mut c, leader) = documents_cluster();
    let get = json!({"op":"doc_get", "collection":"Hosts", "id":"absent"});
    let ids: Vec<_> = (0..64)
        .map(|_| c.submit_cmd(leader, "fleet", "read", "did:key:op", get.clone()))
        .collect();
    let overflow = c.submit_cmd(leader, "fleet", "read", "did:key:op", get.clone());
    assert_eq!(
        c.call_reply(leader, &overflow).as_ref().unwrap_err(),
        "too many pending reads"
    );
    // Advance only the host clock, without delivering any queued messages.
    c.step += 101;
    c.drive(1);
    for id in ids {
        assert_eq!(
            c.call_reply(leader, &id).as_ref().unwrap_err(),
            "quorum read timed out"
        );
    }
    let response = doc_call(&mut c, leader, "after-timeout", get);
    assert_eq!(response["document"], Value::Null);
    assert_eq!(response["consistency"], "quorum");
}

#[test]
fn document_projection_waits_for_a_majority_but_not_every_member() {
    let (mut c, leader) = documents_cluster();
    let lagging = (leader + 1) % 3;
    let voter = (leader + 2) % 3;
    c.isolated.insert(leader);
    let before = c.hosts[leader].kv_batches;
    let id = c.submit_cmd(leader, "fleet", "propose", "did:key:op", put_host("a", 0));
    c.drive(2);
    assert!(c.hosts[leader].kv_batches > before);
    assert!(!c.hosts[leader].call_replies.contains_key(&id));
    for host in &c.hosts {
        assert!(!host.docs.contains_key("RaftDocumentView"));
    }
    c.isolated.remove(&leader);
    c.isolated.insert(lagging);
    c.drive(10);
    let version = c.call_ok(leader, &id)["output"]["version"].clone();
    assert!(version.as_u64().unwrap() > 0);
    for i in [leader, voter] {
        assert_eq!(c.hosts[i].docs["RaftDocumentView"][0]["version"], version);
    }
    assert!(!c.hosts[lagging].docs.contains_key("RaftDocumentView"));
    let before = c.hosts[leader].docs["RaftDocumentView"].clone();
    doc_call(&mut c, leader, "propose", put_host("a", 0));
    doc_call(&mut c, leader, "stale", put_host("a", 0));
    assert_eq!(before, c.hosts[leader].docs["RaftDocumentView"]);
    c.isolated.remove(&lagging);
    c.drive(50);
    assert_eq!(
        c.hosts[lagging].docs["RaftDocumentView"][0]["version"],
        version
    );
}
