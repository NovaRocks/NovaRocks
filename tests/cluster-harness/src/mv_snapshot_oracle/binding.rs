// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use super::*;
use std::collections::BTreeMap;

const RECORD: &str = "novarocks.doc.v2.record.novarocks.mv~publication";

/// Only the first non-replace snapshot can publish. Its parents are irrelevant
/// even when both records have disappeared (e.g. a storage reset).
pub fn publication_carrier<'a>(
    snapshots: &BTreeMap<i64, &'a Value>,
    mut start: Option<i64>,
) -> Result<Option<&'a Value>> {
    let mut visited = BTreeSet::new();
    while let Some(id) = start {
        ensure!(visited.insert(id), "cycle in S ancestry");
        let Some(&snapshot) = snapshots.get(&id) else {
            return Ok(None);
        };
        let summary = &snapshot["summary"];
        match summary["operation"].as_str() {
            Some("replace") => {
                start = match snapshot.get("parent-snapshot-id") {
                    None | Some(Value::Null) => None,
                    Some(parent) => Some(parent.as_i64().context("invalid S parent")?),
                };
            }
            Some("append" | "overwrite" | "delete") => {
                return match (summary.get(RECORD), summary.get(REFRESH_STATE)) {
                    (None, None) => Ok(None),
                    (Some(Value::String(_)), Some(Value::String(_))) => Ok(Some(snapshot)),
                    _ => anyhow::bail!("missing or invalid publication pair on S snapshot {id}"),
                };
            }
            _ => anyhow::bail!("unexpected operation on S snapshot {id}"),
        }
    }
    Ok(None)
}

// This projection reads only public source identities and selections. The
// SQL graph reader also checks source structure, digests and document links.
#[derive(Clone, PartialEq, Message)]
struct Binding {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(message, repeated, tag = "3")]
    occurrences: Vec<Occurrence>,
    #[prost(message, repeated, tag = "5")]
    dependencies: Vec<Dependency>,
    #[prost(message, optional, tag = "7")]
    state: Option<StateBinding>,
    #[prost(message, optional, tag = "8")]
    view: Option<View>,
}

#[derive(Clone, PartialEq, Message)]
struct View {
    #[prost(bytes = "vec", tag = "2")]
    uuid: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct StateBinding {
    #[prost(bytes = "vec", optional, tag = "4")]
    layout: Option<Vec<u8>>,
}

#[derive(Clone, PartialEq, Message)]
struct Occurrence {
    #[prost(uint32, optional, tag = "1")]
    id: Option<u32>,
    #[prost(string, tag = "2")]
    catalog: String,
    #[prost(string, repeated, tag = "3")]
    namespace: Vec<String>,
    #[prost(string, tag = "4")]
    name: String,
    #[prost(bytes = "vec", tag = "6")]
    object: Vec<u8>,
    #[prost(bytes = "vec", tag = "8")]
    format: Vec<u8>,
    #[prost(bytes = "vec", tag = "17")]
    selection: Vec<u8>,
    #[prost(uint32, repeated, tag = "18")]
    path: Vec<u32>,
}

#[derive(Clone, PartialEq, Message)]
struct Dependency {
    #[prost(string, tag = "4")]
    catalog: String,
    #[prost(string, repeated, tag = "5")]
    namespace: Vec<String>,
    #[prost(string, tag = "6")]
    name: String,
    #[prost(bytes = "vec", tag = "7")]
    uuid: Vec<u8>,
    #[prost(sint32, tag = "8")]
    version_id: i32,
}

pub fn verify_binding(
    bytes: &[u8],
    payload: &[u8],
    state: &RefreshState,
) -> Result<CompactPublication> {
    let binding = Binding::decode(bytes)?;
    ensure!(binding.version == 8, "unknown binding version");
    let view = binding.view.context("missing B view")?;
    ensure!(
        uuid::Uuid::from_slice(&view.uuid)?.to_string() == state.view_uuid,
        "wrong refresh-state target"
    );
    let active = binding.state.is_some_and(|s| s.layout.is_some());
    let publication = compact_publication(payload, active)?;
    ensure!(
        binding.occurrences.len() == publication.inputs.len(),
        "B/P endpoint count differs"
    );
    let mut expected = BTreeSet::new();
    let mut ids = BTreeSet::new();
    for (table, &snapshot_id) in binding.occurrences.into_iter().zip(&publication.inputs) {
        ensure!(
            ids.insert(table.id.context("missing B occurrence ID")?),
            "duplicate B occurrence"
        );
        ensure!(
            table
                .path
                .iter()
                .all(|index| (*index as usize) < binding.dependencies.len()),
            "invalid B dependency path"
        );
        let selection = Selection::decode(&table.selection)?;
        ensure!(
            table.format.as_slice()
                == b"\x0a\x07iceberg\x12\x15connector-snapshot-id\x18\x01\x20\x09",
            "invalid Iceberg data version descriptor"
        );
        let uuid = table
            .object
            .strip_prefix(b"NRMVFCT1\0\x07iceberg\0\x19connector-table-object-id\0\x01\0\x24")
            .context("invalid Iceberg object descriptor")?;
        let uuid = std::str::from_utf8(uuid)?;
        ensure!(
            uuid::Uuid::parse_str(uuid)?.to_string() == uuid,
            "invalid Iceberg UUID"
        );
        expected.insert(SourceState::Table {
            catalog: table.catalog,
            namespace: table.namespace,
            name: table.name,
            uuid: uuid.to_owned(),
            snapshot_id,
            reference: selection.reference(snapshot_id)?,
        });
    }
    for dep in binding.dependencies {
        expected.insert(SourceState::View {
            catalog: dep.catalog,
            namespace: dep.namespace,
            name: dep.name,
            uuid: uuid::Uuid::from_slice(&dep.uuid)?.to_string(),
            version_id: dep.version_id,
        });
    }
    ensure!(
        expected.iter().eq(state.source_set()?),
        "B/P projection differs from refresh-state"
    );
    Ok(publication)
}

/// Paths are relative to the explicit sample index. Inputs are independently
/// frozen at publication time, never inferred from the public projection.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RefreshSample {
    pub scenario: String,
    pub metadata: String,
    pub storage_uuid: String,
    pub scan_snapshot: i64,
    pub publication_snapshot: i64,
    pub raw: String,
    pub sha256: String,
    pub expected: RefreshState,
    pub inputs: Vec<Option<i64>>,
}

pub fn verify_sample(metadata: &Value, sample: &RefreshSample, raw: &str) -> Result<()> {
    let metadata = metadata.get("metadata").unwrap_or(metadata);
    ensure!(
        metadata["table-uuid"] == sample.storage_uuid,
        "wrong S UUID"
    );
    ensure!(
        metadata["current-snapshot-id"] == sample.scan_snapshot,
        "wrong scan snapshot"
    );
    let mut snapshots = BTreeMap::new();
    for snapshot in metadata["snapshots"]
        .as_array()
        .context("missing S snapshots")?
    {
        let id = snapshot["snapshot-id"]
            .as_i64()
            .context("invalid S snapshot")?;
        ensure!(
            snapshots.insert(id, snapshot).is_none(),
            "duplicate S snapshot"
        );
    }
    let snapshot = publication_carrier(&snapshots, Some(sample.scan_snapshot))?
        .context("no applicable publication")?;
    ensure!(
        snapshot["snapshot-id"] == sample.publication_snapshot,
        "wrong publication snapshot"
    );
    let summary = &snapshot["summary"];
    ensure!(
        summary[REFRESH_STATE] == raw && format!("{:x}", Sha256::digest(raw)) == sample.sha256,
        "refresh-state bytes differ"
    );
    let state = RefreshState::from_summary_text(raw)?;
    ensure!(
        state.view_uuid == sample.expected.view_uuid
            && state.view_version_id == sample.expected.view_version_id
            && state.refresh_start_timestamp_ms == sample.expected.refresh_start_timestamp_ms
            && state.source_set()? == sample.expected.source_set()?,
        "unexpected public refresh state"
    );
    let (id, body) = summary[RECORD]
        .as_str()
        .and_then(crate::publication_catalog::bound_record_payload)
        .context("invalid P frame")?;
    let key = format!("novarocks.doc.v2.rev.{id}");
    let envelope: Value = serde_json::from_str(
        metadata["properties"][key]
            .as_str()
            .context("missing P binding")?,
    )?;
    let binding = binding_bytes(id, &envelope)?;
    let publication = verify_binding(&binding, &decode(body)?, &state)?;
    ensure!(
        publication.inputs == sample.inputs,
        "ordered input snapshots differ"
    );
    Ok(())
}

fn decode(raw: &str) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    ensure!(
        crate::publication_catalog::visit_base64url(raw, |byte| out.push(byte)) == Some(true),
        "invalid base64url"
    );
    Ok(out)
}

fn binding_bytes(id: &str, envelope: &Value) -> Result<Vec<u8>> {
    ensure!(
        envelope["v"] == 2
            && envelope["id"] == id
            && envelope["owner"] == "novarocks.mv"
            && envelope["name"] == "binding"
            && envelope["format"]["owner"] == "novarocks.mv"
            && envelope["format"]["name"] == "binding"
            && envelope["format"]["version"] == 8,
        "unexpected B envelope"
    );
    let binding = decode(envelope["content"].as_str().context("missing B content")?)?;
    let mut hash = Sha256::new();
    hash.update(b"novarocks-document-identity/v2\0");
    for field in ["novarocks.mv", "binding", "novarocks.mv", "binding"] {
        hash.update((field.len() as u32).to_be_bytes());
        hash.update(field);
    }
    hash.update(8_u32.to_be_bytes());
    let refs = envelope["refs"]
        .as_array()
        .context("missing B references")?;
    hash.update((refs.len() as u32).to_be_bytes());
    for reference in refs {
        let rel = reference["rel"].as_str().context("invalid B relation")?;
        hash.update((rel.len() as u32).to_be_bytes());
        hash.update(rel);
        let revision = reference["id"].as_str().context("invalid B revision")?;
        ensure!(
            revision.is_ascii() && revision.len() == 64,
            "invalid B revision"
        );
        for index in (0..64).step_by(2) {
            hash.update([u8::from_str_radix(&revision[index..index + 2], 16)?]);
        }
    }
    hash.update((binding.len() as u64).to_be_bytes());
    hash.update(&binding);
    ensure!(
        format!("{:x}", hash.finalize()) == id,
        "B revision mismatch"
    );
    Ok(binding)
}
