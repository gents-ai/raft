//! Small schema-bound document collections held in a group's replicated state.
//! Ordered maps keep snapshots and command digests independent of field order.
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::{CoordOutput, CoordState};

const MAX_COLLECTIONS: usize = 32;
const MAX_DOCUMENTS: usize = 128;
const MAX_FIELDS: usize = 64;
const MAX_BODY_BYTES: usize = 8 * 1024;
const MAX_COLLECTION_BYTES: usize = 128 * 1024;
const MAX_SAFE_INT: u64 = (1 << 53) - 1;

pub type DocumentBody = BTreeMap<String, DocumentValue>;
pub type DocumentSchema = BTreeMap<String, String>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum DocumentValue {
    String(String),
    Int(i64),
    Boolean(bool),
    Strings(Vec<String>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Document {
    /// A deletion leaves a versioned tombstone. Only a write that names its
    /// version may recreate the document, even after request dedup expires.
    pub body: Option<DocumentBody>,
    pub version: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Collection {
    pub schema: DocumentSchema,
    /// Schema creation index, unchanged by document mutations.
    pub version: u64,
    pub documents: BTreeMap<String, Document>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DocumentOutcome {
    Applied,
    CollectionExists,
    CollectionConflict,
    CollectionNotFound,
    InvalidName,
    InvalidSchema,
    InvalidBody,
    VersionMismatch,
    NotFound,
    CapacityExceeded,
}

pub fn valid_collection_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && !name.as_bytes()[0].is_ascii_digit()
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

pub fn valid_document_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-:/".contains(&b))
}

fn field_type(spec: &str) -> &str {
    spec.strip_suffix('!').unwrap_or(spec)
}

fn valid_schema(schema: &DocumentSchema) -> bool {
    (1..=MAX_FIELDS).contains(&schema.len())
        && schema.iter().all(|(key, spec)| {
            valid_collection_name(key)
                && matches!(field_type(spec), "String" | "Int" | "Boolean" | "[String]")
        })
}

fn valid_body(schema: &DocumentSchema, body: &DocumentBody) -> bool {
    use DocumentValue::*;
    schema
        .iter()
        .all(|(name, spec)| !spec.ends_with('!') || body.contains_key(name))
        && body.iter().all(
            |(key, value)| match (schema.get(key).map(|s| field_type(s)), value) {
                (Some("String"), String(_))
                | (Some("Boolean"), Boolean(_))
                | (Some("[String]"), Strings(_)) => true,
                (Some("Int"), Int(n)) => n.unsigned_abs() <= MAX_SAFE_INT,
                _ => false,
            },
        )
        && serde_json::to_vec(body).is_ok_and(|b| b.len() <= MAX_BODY_BYTES)
}

pub(crate) fn within_limits(collections: &BTreeMap<String, Collection>) -> bool {
    let count: usize = collections.values().map(|c| c.documents.len()).sum();
    if count > MAX_DOCUMENTS || collections.len() > MAX_COLLECTIONS {
        return false;
    }
    // A deletion can replace {} with null and a one-digit version with 20
    // digits. A full group must still be able to delete every live document.
    let live = collections
        .values()
        .flat_map(|c| c.documents.values())
        .filter(|d| d.body.is_some())
        .count();
    serde_json::to_vec(collections)
        .is_ok_and(|bytes| bytes.len() + 21 * live <= MAX_COLLECTION_BYTES)
}

/// Lean owner: CoordinationSM.documentGuard. Absent keys start at zero.
/// A tombstone is absent for delete, but its version still fences puts.
pub fn document_guard(current: u64, live: bool, expected: u64, delete: bool) -> DocumentOutcome {
    if current != expected {
        DocumentOutcome::VersionMismatch
    } else if delete && !live {
        DocumentOutcome::NotFound
    } else {
        DocumentOutcome::Applied
    }
}

fn receipt(outcome: DocumentOutcome, version: u64) -> CoordOutput {
    CoordOutput::Document {
        outcome,
        version: (outcome == DocumentOutcome::Applied).then_some(version),
    }
}

pub(super) fn create_collection(
    state: &mut CoordState,
    index: u64,
    name: String,
    schema: DocumentSchema,
) -> CoordOutput {
    use DocumentOutcome::*;
    state.last_applied_index = index;
    let outcome = if !valid_collection_name(&name) {
        InvalidName
    } else if !valid_schema(&schema) {
        InvalidSchema
    } else if state.collection_conflicts.contains(&name) {
        CollectionConflict
    } else if state.collections.contains_key(&name) {
        CollectionExists
    } else {
        state.collections.insert(
            name.clone(),
            Collection {
                schema,
                version: index,
                documents: BTreeMap::new(),
            },
        );
        if within_limits(&state.collections) {
            Applied
        } else {
            state.collections.remove(&name);
            CapacityExceeded
        }
    };
    receipt(outcome, index)
}

pub(super) fn write_document(
    state: &mut CoordState,
    index: u64,
    name: String,
    id: String,
    body: Option<DocumentBody>,
    expected: u64,
) -> CoordOutput {
    use DocumentOutcome::*;
    state.last_applied_index = index;
    if !valid_collection_name(&name) || !valid_document_id(&id) {
        return receipt(InvalidName, index);
    }
    if state.collection_conflicts.contains(&name) {
        return receipt(CollectionConflict, index);
    }
    let Some(collection) = state.collections.get_mut(&name) else {
        return receipt(CollectionNotFound, index);
    };
    let previous = collection.documents.get(&id);
    let current = previous.map_or(0, |doc| doc.version);
    let live = previous.is_some_and(|doc| doc.body.is_some());
    let outcome = document_guard(current, live, expected, body.is_none());
    if outcome != Applied {
        return receipt(outcome, index);
    }
    if body
        .as_ref()
        .is_some_and(|b| !valid_body(&collection.schema, b))
    {
        return receipt(InvalidBody, index);
    }
    // Reconciled checkpoints can start a new log at index zero. Never reuse
    // an old document version on the new lineage.
    let Some(next) = current.checked_add(1) else {
        return receipt(CapacityExceeded, index);
    };
    let version = index.max(next);
    let old = collection
        .documents
        .insert(id.clone(), Document { body, version });
    if !within_limits(&state.collections) {
        let docs = &mut state
            .collections
            .get_mut(&name)
            .expect("existing collection")
            .documents;
        match old {
            Some(doc) => {
                docs.insert(id, doc);
            }
            None => {
                docs.remove(&id);
            }
        }
        return receipt(CapacityExceeded, index);
    }
    receipt(Applied, version)
}
