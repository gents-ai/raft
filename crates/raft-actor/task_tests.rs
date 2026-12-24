#[test]
fn snapshot_repairs_failed_task_creates_and_updates_at_the_deadline() {
    use crate::store::{project_coord_state, retry_views, ViewDocCache};
    use defra_raft_core::{apply_task_enqueue, CoordState};

    for prune in [false, true] {
        let mut host = SimNode::new("did:key:n1", "addr-1");
        let mut cache = ViewDocCache::default();
        let mut state = CoordState::default();
        apply_task_enqueue(&mut state, 1, "a", "q", "payload");
        project_coord_state(&mut host, "jobs", &state, &mut cache, prune);
        let original = host.docs["RaftTaskView"][0]["_docID"].clone();
        apply_task_enqueue(&mut state, 2, "b", "q", "payload");
        host.fail_tasks = true;
        project_coord_state(&mut host, "jobs", &state, &mut cache, prune);
        assert_eq!(host.task_writes, 3);
        host.fail_tasks = false;
        host.now_ms = 999;
        retry_views(&mut host, "jobs", &state, &mut cache);
        assert_eq!(host.task_writes, 3);
        for expected in [4, 5] {
            host.now_ms += 1;
            retry_views(&mut host, "jobs", &state, &mut cache);
            assert_eq!(host.task_writes, expected);
        }
        let rows = &host.docs["RaftTaskView"];
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["_docID"], original);
        assert_eq!(rows[0]["updated_at_index"], 2);
        assert_eq!(rows[1]["task_id"], "b");

        host.fail_tasks = true;
        project_coord_state(&mut host, "jobs", &state, &mut cache, prune);
        state.tasks.clear();
        host.fail_tasks = false;
        project_coord_state(&mut host, "jobs", &state, &mut cache, prune);
        let before = (host.task_writes, host.doc_queries);
        host.now_ms += 1_000;
        retry_views(&mut host, "jobs", &state, &mut cache);
        assert_eq!((host.task_writes, host.doc_queries), before);
    }
}

#[test]
fn snapshot_retries_only_the_task_hidden_beyond_a_full_page() {
    use crate::store::{project_coord_state, retry_views, ViewDocCache};
    use defra_raft_core::{apply_task_enqueue, CoordState};

    let mut host = SimNode::new("did:key:n1", "addr-1");
    let mut cache = ViewDocCache::default();
    let mut state = CoordState::default();
    for i in 1..=257 {
        apply_task_enqueue(&mut state, i, &format!("task-{i}"), "q", "payload");
    }
    project_coord_state(&mut host, "jobs", &state, &mut cache, false);
    let original = host.docs["RaftTaskView"][256]["_docID"].clone();

    state.last_applied_index += 1;
    host.fail_task_lookup = true;
    project_coord_state(&mut host, "jobs", &state, &mut cache, true);
    assert_eq!(host.task_writes, 257 + 256, "blind create after failed lookup");
    assert_eq!(host.docs["RaftTaskView"][256]["updated_at_index"], 257);

    host.fail_task_lookup = false;
    host.now_ms = 1_000;
    retry_views(&mut host, "jobs", &state, &mut cache);
    retry_views(&mut host, "jobs", &state, &mut cache);
    let rows = &host.docs["RaftTaskView"];
    assert_eq!(host.task_writes, 257 + 257, "rewrote a healthy task");
    assert_eq!(rows.len(), 257);
    assert_eq!(rows[256]["_docID"], original);
    assert_eq!(rows[256]["updated_at_index"], 258);
}

#[test]
fn halted_group_does_not_retry_a_failed_task_projection() {
    let mut c = SimCluster::new(3);
    c.create_group("jobs");
    let l = c.wait_leader("jobs");
    c.hosts[l].fail_tasks = true;
    for id in ["first", "second"] {
        c.submit_cmd(
            l,
            "jobs",
            id,
            "did:key:worker",
            json!({"op":"task_enqueue", "queue":"q", "task_id":id, "payload":"abc"}),
        );
        c.drive(8);
        assert_eq!(c.hosts[l].task_writes, 1);
        c.hosts[l].fail_wal = true;
    }
    assert_eq!(status_row(&c, l)["halted"], true);
    c.hosts[l].fail_tasks = false;
    c.drive(40);
    assert_eq!(c.hosts[l].task_writes, 1);
}
