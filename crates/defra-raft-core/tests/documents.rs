//! Exercise the wire format, committed state and checkpoint recovery together.
use defra_raft_core::{
    reconcile_forked_state, CoordCommand, CoordOutput, CoordState, CoordinationStateMachine as Sm,
    DocumentOutcome::{self, *},
    ReplicatedCommand, StateMachine,
};
use serde_json::{json, Value};

fn create() -> CoordCommand {
    serde_json::from_value(json!({
        "op": "collection_create", "collection": "FleetHost",
        "schema": {"site": "String!", "enabled": "Boolean", "cores": "Int", "tags": "[String]"}
    }))
    .unwrap()
}

fn put(id: &str, expected_version: u64, body: Value) -> CoordCommand {
    serde_json::from_value(json!({
        "op": "doc_put", "collection": "FleetHost", "id": id, "expected_version": expected_version, "body": body
    })).unwrap()
}

fn delete(id: &str, expected_version: u64) -> CoordCommand {
    CoordCommand::DocDelete {
        collection: "FleetHost".into(),
        id: id.into(),
        expected_version,
    }
}

fn write(sm: &mut Sm, cmd: CoordCommand, want: DocumentOutcome) {
    let index = sm.last_applied() + 1;
    let before = sm.state().collections.clone();
    let output = sm.apply(index, 1, cmd);
    assert_eq!(
        output,
        CoordOutput::Document {
            outcome: want,
            version: (want == Applied).then_some(index),
        }
    );
    assert_eq!(sm.last_applied(), index);
    if want != Applied {
        assert_eq!(sm.state().collections, before);
    }
}

#[test]
fn enforce_closed_schemas_and_safe_scalar_types_at_commit() {
    let mut sm = Sm::default();
    let valid =
        json!({"site":"east","enabled":true,"cores":-9007199254740991_i64,"tags":["gpu","arm"]});
    write(&mut sm, put("host", 0, valid.clone()), CollectionNotFound);
    for schema in [
        json!({}),
        json!({"6-":"Int"}),
        json!({"foo":"String!!"}),
        json!({"bar":"Float"}),
    ] {
        write(
            &mut sm,
            CoordCommand::CollectionCreate {
                collection: "FleetHost".into(),
                schema: serde_json::from_value(schema).unwrap(),
            },
            InvalidSchema,
        );
    }
    write(&mut sm, create(), Applied);
    write(&mut sm, create(), CollectionExists);
    for id in ["", "bad id", &"x".repeat(129)] {
        write(&mut sm, put(id, 0, valid.clone()), InvalidName);
    }
    for body in [
        json!({"cores": 3}),
        json!({"site": "east", "extra": true}),
        json!({"site": "east", "cores": 9007199254740992_i64}),
        json!({"site": "east", "enabled": 0}),
        json!({"site": "east", "tags": "gpu"}),
        json!({"site": "s".repeat(8192)}),
    ] {
        write(&mut sm, put("host", 0, body), InvalidBody);
    }
    for unsupported in [
        json!(null),
        json!(1.23),
        json!({"nested":true}),
        json!(["abc", 1]),
    ] {
        assert!(serde_json::from_value::<CoordCommand>(json!({
            "op":"doc_put", "collection":"FleetHost", "id":"host", "expected_version":0,
            "body":{"site":unsupported}
        }))
        .is_err());
    }
    write(&mut sm, put("node:1", 0, valid), Applied);
    let version = sm.last_applied();
    write(
        &mut sm,
        put("node:1", version, json!({"site":"west"})),
        Applied,
    );
    let doc = &sm.state().collections["FleetHost"].documents["node:1"];
    assert_eq!(
        serde_json::to_value(&doc.body).unwrap(),
        json!({"site":"west"})
    );
}

#[test]
fn cbor_roundtrip_keeps_receipts_and_tombstones_despite_reordered_retries() {
    let mut sm = Sm::default();
    assert!(serde_json::to_value(sm.snapshot())
        .unwrap()
        .get("collections")
        .is_none());
    write(&mut sm, create(), Applied);
    let op = ReplicatedCommand {
        request_id: Some("r1".into()),
        principal_did: Some("agent".into()),
        leader_tick: None,
        cmd: put(
            "host",
            0,
            json!({"site":"north","cores":-8,"enabled":false,"tags":["a","b"]}),
        ),
    };
    let first = sm.apply_replicated(2, 1, op.clone());
    assert_eq!(
        first.1,
        CoordOutput::Document {
            outcome: Applied,
            version: Some(2)
        }
    );
    let mut bytes = Vec::new();
    ciborium::into_writer(&sm.snapshot(), &mut bytes).unwrap();
    assert_eq!(
        ciborium::from_reader::<CoordState, _>(&bytes[..]).unwrap(),
        sm.snapshot()
    );
    write(&mut sm, delete("host", 2), Applied);
    let mut bytes = Vec::new();
    ciborium::into_writer(&sm.snapshot(), &mut bytes).unwrap();
    let mut restart = Sm::default();
    restart.restore(ciborium::from_reader(&bytes[..]).unwrap());
    assert_eq!(restart.state(), sm.state());
    assert_eq!(restart.apply_replicated(4, 2, op.clone()), first);
    let mut wrong = op.clone();
    wrong.cmd = put("host", 0, json!({"site":"south"}));
    assert!(matches!(
        restart.apply_replicated(5, 2, wrong).1,
        CoordOutput::RequestIdConflict { .. }
    ));
    let mut other = op.clone();
    other.principal_did = Some("another".into());
    assert_eq!(
        restart.apply_replicated(6, 2, other).1,
        CoordOutput::Document {
            outcome: VersionMismatch,
            version: None
        }
    );
    write(&mut restart, op.cmd, VersionMismatch);
    write(&mut restart, delete("host", 3), NotFound);
    write(&mut restart, delete("absent", 0), NotFound);
    write(&mut restart, put("host", 3, json!({"site":"new"})), Applied);
    write(&mut restart, delete("host", 2), VersionMismatch);
}

#[test]
fn group_limits_include_tombstones_and_reserve_space_for_deletes() {
    let mut sm = Sm::default();
    write(&mut sm, create(), Applied);
    for i in 0..128 {
        write(
            &mut sm,
            put(&i.to_string(), 0, json!({"site":"x"})),
            Applied,
        );
    }
    write(&mut sm, delete("0", 2), Applied);
    write(
        &mut sm,
        put("one-more", 0, json!({"site":"x"})),
        CapacityExceeded,
    );
    let mut sm = Sm::default();
    write(&mut sm, create(), Applied);
    for i in 0..16 {
        write(
            &mut sm,
            put(&i.to_string(), 0, json!({"site":"s".repeat(8000)})),
            Applied,
        );
    }
    write(
        &mut sm,
        put("overflow", 0, json!({"site":"s".repeat(8000)})),
        CapacityExceeded,
    );
    write(&mut sm, delete("0", 2), Applied);
    write(
        &mut sm,
        put("fits", 0, json!({"site":"s".repeat(8000)})),
        Applied,
    );
}

#[test]
fn recovery_preserves_one_sided_deletes_and_fences_ambiguous_forks() {
    let mut sm = Sm::default();
    write(&mut sm, create(), Applied);
    write(&mut sm, put("host", 0, json!({"site":"start"})), Applied);
    let base = sm.snapshot();
    write(&mut sm, delete("host", 2), Applied);
    let deleted = sm.snapshot();
    let unopposed = reconcile_forked_state(Some(&base), &base, &deleted);
    assert!(unopposed.collection_conflicts.is_empty());
    assert_eq!(unopposed.merged.collections, deleted.collections);
    sm.restore(unopposed.merged);
    assert_eq!(
        sm.apply(1, 2, put("host", 3, json!({"site":"after"}))),
        CoordOutput::Document {
            outcome: Applied,
            version: Some(4)
        }
    );
    sm.restore(base.clone());
    write(&mut sm, put("host", 2, json!({"site":"branch"})), Applied);
    let fork = reconcile_forked_state(Some(&base), &sm.snapshot(), &deleted);
    assert_eq!(fork.collection_conflicts, ["FleetHost"]);
    assert!(fork.merged.collections.is_empty());
    let again = reconcile_forked_state(None, &fork.merged, &base);
    assert_eq!(again.collection_conflicts, ["FleetHost"]);
    let state: CoordState =
        serde_json::from_value(serde_json::to_value(again.merged).unwrap()).unwrap();
    sm.restore(state);
    write(&mut sm, create(), CollectionConflict);
    write(
        &mut sm,
        put("host", 0, json!({"site":"stale"})),
        CollectionConflict,
    );
}

#[test]
fn overflow_withholds_only_disputed_collections_and_missing_history_is_fenced() {
    let mut sm = Sm::default();
    write(&mut sm, create(), Applied);
    for i in 0..100 {
        write(
            &mut sm,
            put(&i.to_string(), 0, json!({"site":"x"})),
            Applied,
        );
    }
    let base = sm.snapshot();
    let branch = |name: &str| {
        let mut extra = Sm::default();
        write(&mut extra, create(), Applied);
        for i in 0..20 {
            write(
                &mut extra,
                put(&i.to_string(), 0, json!({"site":name})),
                Applied,
            );
        }
        let mut s = base.clone();
        s.collections.insert(
            name.into(),
            extra.snapshot().collections.remove("FleetHost").unwrap(),
        );
        s
    };
    let (a, b) = (branch("Y"), branch("Z"));
    for (l, r) in [(&a, &b), (&b, &a)] {
        let recovered = reconcile_forked_state(Some(&base), l, r);
        assert_eq!(recovered.merged.collections, base.collections);
        assert_eq!(recovered.collection_conflicts, ["Y", "Z"]);
    }
    let empty = CoordState::default();
    assert_eq!(
        reconcile_forked_state(None, &empty, &a).merged.collections,
        a.collections
    );
    assert_eq!(
        reconcile_forked_state(Some(&base), &empty, &empty).collection_conflicts,
        ["FleetHost"]
    );
}
