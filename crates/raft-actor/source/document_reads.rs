//! Serve documents from applied state. Projected Defra documents are never
//! evidence of commitment, even when their version looks recent.
use super::{GroupRuntime, MultiRaftActor};
use crate::host::HostClient;
use defra_raft_core::{
    valid_collection_name, valid_document_id, Document, MemberKind, RaftAction, Role, StateMachine,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Consistency {
    Local,
    #[default]
    Quorum,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Query {
    DocGet {
        collection: String,
        id: String,
        #[serde(default)]
        consistency: Consistency,
    },
    DocList {
        collection: String,
        after: Option<String>,
        limit: Option<usize>,
        #[serde(default)]
        consistency: Consistency,
    },
}

impl Query {
    fn validate(&self) -> Result<Consistency, String> {
        let (name, consistency) = match self {
            Self::DocGet {
                collection,
                id,
                consistency,
            } => {
                if !valid_document_id(id) {
                    return Err("invalid document id".into());
                }
                (collection, consistency)
            }
            Self::DocList {
                collection,
                after,
                limit,
                consistency,
            } => {
                if after.as_ref().is_some_and(|id| !valid_document_id(id))
                    || !matches!(limit.unwrap_or(16), 1..=16)
                {
                    return Err("invalid document cursor or limit".into());
                }
                (collection, consistency)
            }
        };
        if !valid_collection_name(name) {
            return Err("invalid collection".into());
        }
        Ok(*consistency)
    }

    fn render(&self, g: &GroupRuntime, fence: Option<u64>) -> Result<Value, String> {
        fn row(id: &str, doc: &Document) -> Value {
            json!({"id":id, "body":doc.body, "version":doc.version, "deleted":doc.body.is_none()})
        }
        let name = match self {
            Self::DocGet { collection, .. } | Self::DocList { collection, .. } => collection,
        };
        if g.sm.state().collection_conflicts.contains(name) {
            return Err("collection_conflict".into());
        }
        let collection =
            g.sm.state()
                .collections
                .get(name)
                .ok_or("collection not found")?;
        let mut reply = json!({
            "group_id": g.meta.group_id, "collection": name,
            "consistency": if fence.is_some() { "quorum" } else { "local" },
            "applied_index": g.sm.last_applied(),
        });
        if let Some(index) = fence {
            reply["read_index"] = json!(index);
        }
        match self {
            Self::DocGet { id, .. } => {
                reply["document"] = json!(collection.documents.get(id).map(|d| row(id, d)));
            }
            Self::DocList { after, limit, .. } => {
                let mut docs = collection
                    .documents
                    .iter()
                    .filter(|(id, _)| after.as_ref().is_none_or(|a| *id > a));
                let rows: Vec<_> = docs
                    .by_ref()
                    .take(limit.unwrap_or(16))
                    .map(|(id, d)| row(id, d))
                    .collect();
                reply["next_after"] = if docs.next().is_some() {
                    rows.last().expect("nonempty page")["id"].clone()
                } else {
                    Value::Null
                };
                reply["documents"] = Value::Array(rows);
            }
        }
        Ok(reply)
    }
}

struct Pending {
    call: String,
    query: Query,
    term: u64,
    deadline: u64,
    fence: Option<u64>,
}

#[derive(Default)]
pub(super) struct Reads {
    next: u64,
    pending: BTreeMap<u64, Pending>,
}

impl MultiRaftActor {
    pub(super) fn read_document<H: HostClient>(
        &mut self,
        host: &mut H,
        group: &str,
        call: &str,
        command: Value,
    ) {
        let start = || -> Result<Vec<RaftAction>, String> {
            let query: Query = serde_json::from_value(command).map_err(|e| e.to_string())?;
            let g = self.groups.get_mut(group).ok_or("unknown group")?;
            if g.halted || g.raft.conf().member_kind(g.raft.self_did()) == MemberKind::Absent {
                return Err("group unavailable".into());
            }
            if matches!(query.validate()?, Consistency::Local) {
                let reply = query.render(g, None)?;
                Self::reply_call_ok(host, call, &reply);
                return Ok(Vec::new());
            }
            if g.reads.pending.len() >= 64 {
                return Err("too many pending reads".into());
            }
            let id = g
                .reads
                .next
                .checked_add(1)
                .ok_or("read counter exhausted")?;
            let actions = g.raft.request_read_index(id).map_err(|e| e.to_string())?;
            g.reads.next = id;
            g.reads.pending.insert(
                id,
                Pending {
                    call: call.into(),
                    query,
                    term: g.raft.current_term(),
                    deadline: host.monotonic_ms().saturating_add(5_000),
                    fence: None,
                },
            );
            Ok(actions)
        };
        match start() {
            Ok(actions) if !actions.is_empty() => self.execute_actions(host, group, actions),
            Ok(_) => {}
            Err(err) => Self::reply_call_err(host, call, &err),
        }
    }
}

impl GroupRuntime {
    pub(super) fn confirm_read(&mut self, id: u64, index: u64) {
        if let Some(p) = self.reads.pending.get_mut(&id) {
            p.fence = Some(index);
        }
    }

    pub(super) fn fail_read<H: HostClient>(&mut self, host: &mut H, id: u64, reason: &str) {
        if let Some(p) = self.reads.pending.remove(&id) {
            self.raft.cancel_read_index(id);
            MultiRaftActor::reply_call_err(host, &p.call, reason);
        }
    }

    /// Run after persistence and apply, including on ticks with no other actions.
    pub(super) fn finish_reads<H: HostClient>(&mut self, host: &mut H) {
        if self.reads.pending.is_empty() {
            return;
        }
        let now = host.monotonic_ms();
        let ids: Vec<_> = self.reads.pending.keys().copied().collect();
        for id in ids {
            let p = &self.reads.pending[&id];
            if self.halted || self.raft.role() != Role::Leader || p.term != self.raft.current_term()
            {
                self.fail_read(host, id, "leadership lost during quorum read");
            } else if now >= p.deadline {
                self.fail_read(host, id, "quorum read timed out");
            } else if p.fence.is_some_and(|index| self.sm.last_applied() >= index) {
                let p = self.reads.pending.remove(&id).expect("pending read");
                match p.query.render(self, p.fence) {
                    Ok(reply) => MultiRaftActor::reply_call_ok(host, &p.call, &reply),
                    Err(err) => MultiRaftActor::reply_call_err(host, &p.call, &err),
                }
            }
        }
    }
}
