//! Validate the tool's argument shape. The replicated state machine owns
//! document schemas, capacity limits and the outcome of conditional writes.
use super::{err_help, require_nonempty};
use serde_json::{json, Map, Value};

pub(super) fn command(
    op: &str,
    args: &[String],
    opts: &Map<String, Value>,
) -> Result<Value, Value> {
    let allowed: &[&str] = match op {
        "collection_create" => &["request_id", "schema"],
        "doc_put" => &["request_id", "expected_version", "body"],
        "doc_delete" => &["request_id", "expected_version"],
        "doc_get" => &["consistency"],
        "doc_list" => &["consistency", "after", "limit"],
        _ => return Err(err_help("unknown document operation")),
    };
    if let Some(key) = opts.keys().find(|k| !allowed.contains(&k.as_str())) {
        return Err(err_help(format!("unknown option `{key}` for {op}")));
    }
    let needs_id = matches!(op, "doc_put" | "doc_delete" | "doc_get");
    if args.len() != if needs_id { 3 } else { 2 } {
        return Err(err_help(if needs_id {
            "expected <group> <collection> <id>"
        } else {
            "expected <group> <collection>"
        }));
    }
    if args.iter().any(|s| s.is_empty() || s.trim() != s) {
        return Err(err_help(
            "arguments must be nonempty without surrounding whitespace",
        ));
    }
    let mut cmd = json!({ "op": op, "collection": args[1] });
    if needs_id {
        cmd["id"] = json!(args[2]);
    }
    if matches!(op, "doc_get" | "doc_list") {
        cmd["consistency"] = match opts.get("consistency") {
            None => json!("quorum"),
            Some(v) if v == "local" || v == "quorum" => v.clone(),
            _ => return Err(err_help("consistency must be quorum or local")),
        };
        if op == "doc_list" {
            cmd["limit"] = match opts.get("limit") {
                None => json!(16),
                Some(v) if matches!(v.as_u64(), Some(1..=16)) => v.clone(),
                _ => return Err(err_help("limit must be an integer in 1..16")),
            };
            if let Some(after) = opts.get("after") {
                require_nonempty(after.as_str().unwrap_or_default(), "after")?;
                cmd["after"] = after.clone();
            }
        }
        return Ok(cmd);
    }
    if opts
        .get("request_id")
        .and_then(Value::as_str)
        .is_some_and(|s| s.len() > 128)
    {
        return Err(err_help("request_id exceeds 128 bytes"));
    }
    if op != "collection_create" {
        let version = opts
            .get("expected_version")
            .and_then(Value::as_u64)
            .ok_or_else(|| err_help("expected_version must be a non-negative integer"))?;
        if op == "doc_delete" && version == 0 {
            return Err(err_help("delete requires a positive expected_version"));
        }
        cmd["expected_version"] = json!(version);
    }
    if op != "doc_delete" {
        let field = if op == "doc_put" { "body" } else { "schema" };
        cmd[field] = opts
            .get(field)
            .filter(|v| v.is_object())
            .ok_or_else(|| err_help(format!("{field} must be an object")))?
            .clone();
    }
    Ok(cmd)
}

// A transport success is insufficient to claim a committed write or quorum read.
pub(super) fn check_reply(envelope: &Value, cmd: &Value, reply: &Value) -> Result<(), Value> {
    let consistent = if let Some(rid) = envelope.get("request_id") {
        reply["request_id"] == *rid
            && reply["status"] == "committed"
            && reply["index"].is_u64()
            && match reply["output"]["kind"].as_str() {
                Some("request_id_conflict") => reply["output"]["request_id"] == *rid,
                Some("document") => {
                    reply["output"]["outcome"].is_string()
                        && (reply["output"]["outcome"] != "applied"
                            || matches!(reply["output"]["version"].as_u64(), Some(1..)))
                }
                _ => false,
            }
    } else {
        let applied = reply["applied_index"].as_u64();
        let confirmed = cmd["consistency"] == "local"
            || reply["read_index"]
                .as_u64()
                .is_some_and(|index| applied >= Some(index));
        applied.is_some()
            && confirmed
            && reply["collection"] == cmd["collection"]
            && reply["consistency"] == cmd["consistency"]
            && if cmd["op"] == "doc_get" {
                reply
                    .get("document")
                    .is_some_and(|d| d.is_null() || d["id"] == cmd["id"])
            } else {
                reply["documents"].is_array()
                    && matches!(
                        reply.get("next_after"),
                        Some(Value::Null | Value::String(_))
                    )
            }
    };
    if reply["group_id"] != envelope["group_id"] || !consistent {
        return Err(json!({ "error": "invalid raft_actor document reply" }));
    }
    Ok(())
}
