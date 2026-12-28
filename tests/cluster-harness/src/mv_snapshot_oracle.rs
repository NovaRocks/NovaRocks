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

//! Independent REST wire oracle for Iceberg materialized-view publications.

use anyhow::{Context, Result, ensure};
use prost::Message;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

pub const REFRESH_STATE: &str = "refresh-state";

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub struct RefreshState {
    pub view_version_id: i32,
    pub refresh_start_timestamp_ms: u64,
    pub source_states: Vec<SourceState>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "kebab-case"
)]
pub enum SourceState {
    Table {
        catalog: String,
        namespace: Vec<String>,
        name: String,
        uuid: String,
        snapshot_id: Option<i64>,
        #[serde(rename = "ref")]
        reference: Option<String>,
    },
    View {
        catalog: String,
        namespace: Vec<String>,
        name: String,
        uuid: String,
        version_id: i32,
    },
}

impl RefreshState {
    pub fn from_summary(summary: &Value) -> Result<Option<Self>> {
        let Some(raw) = summary.get(REFRESH_STATE) else {
            return Ok(None);
        };
        Self::from_summary_text(
            raw.as_str()
                .context("Iceberg refresh-state is not summary text")?,
        )
        .map(Some)
    }

    pub(crate) fn from_summary_text(raw: &str) -> Result<Self> {
        let value =
            serde_json::from_str::<Self>(raw).context("invalid Iceberg refresh-state JSON")?;
        ensure!(
            value.view_version_id > 0,
            "refresh-state has invalid V version"
        );
        Ok(value)
    }

    pub fn table_snapshot(
        &self,
        catalog: &str,
        uuid: &str,
        reference: Option<&str>,
    ) -> Result<Option<i64>> {
        let mut sources = self.source_states.iter().filter_map(|state| {
            if let SourceState::Table {
                catalog: found_catalog,
                uuid: found_uuid,
                reference: found_reference,
                snapshot_id,
                ..
            } = state
                && found_catalog == catalog
                && found_uuid == uuid
                && found_reference.as_deref() == reference
            {
                Some(*snapshot_id)
            } else {
                None
            }
        });
        let snapshot = sources.next().with_context(|| {
            format!("refresh-state lacks S/B source {catalog}/{uuid}/{reference:?}")
        })?;
        ensure!(
            sources.next().is_none(),
            "refresh-state contains repeated table source"
        );
        Ok(snapshot)
    }
}

/// Hash the ordered source facts without recording their values in proxy logs.
pub fn ordered_source_states_sha256(sources: &[SourceState]) -> Result<String> {
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(sources)?)
    ))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompactPublication {
    pub id: [u8; 16],
    pub state_snapshot: Option<i64>,
    pub rows: u64,
    pub policy_sources: Vec<SourceState>,
    pub policy_freshness: u32,
}

// Read the private extension independently of product DTOs.
#[derive(Clone, PartialEq, Message)]
struct PolicyFacts {
    #[prost(message, repeated, tag = "1")]
    sources: Vec<PolicySource>,
    #[prost(uint32, optional, tag = "3")]
    unknown_kinds: Option<u32>,
}

#[derive(Clone, PartialEq, Message)]
struct PolicySource {
    #[prost(string, tag = "1")]
    catalog: String,
    #[prost(string, repeated, tag = "2")]
    namespace: Vec<String>,
    #[prost(string, tag = "3")]
    name: String,
    #[prost(bytes = "vec", tag = "4")]
    uuid: Vec<u8>,
    #[prost(message, optional, tag = "5")]
    table: Option<PolicyTable>,
    #[prost(sint32, optional, tag = "6")]
    version: Option<i32>,
}

#[derive(Clone, PartialEq, Message)]
struct PolicyTable {
    #[prost(sint64, optional, tag = "1")]
    snapshot_id: Option<i64>,
    #[prost(string, optional, tag = "2")]
    reference: Option<String>,
}

impl PolicySource {
    fn read(self) -> Result<SourceState> {
        let Self {
            catalog,
            namespace,
            name,
            uuid,
            table,
            version,
        } = self;
        ensure!(
            !catalog.is_empty() && !name.is_empty(),
            "missing policy source"
        );
        let uuid = uuid::Uuid::from_slice(&uuid)?.to_string();
        Ok(match (table, version) {
            (Some(table), None)
                if matches!(
                    (table.reference.as_deref(), table.snapshot_id),
                    (Some("main"), _) | (None, Some(_))
                ) =>
            {
                SourceState::Table {
                    catalog,
                    namespace,
                    name,
                    uuid,
                    snapshot_id: table.snapshot_id,
                    reference: table.reference,
                }
            }
            (None, Some(version_id)) if version_id > 0 => SourceState::View {
                catalog,
                namespace,
                name,
                uuid,
                version_id,
            },
            _ => anyhow::bail!("invalid P policy source version"),
        })
    }
}

pub fn compact_publication(payload: &[u8], active_layout: bool) -> Result<CompactPublication> {
    let (tag, length) = if active_layout { (8, 33) } else { (7, 25) };
    ensure!(
        payload.len() > length && payload[0] == tag,
        "compact P does not match its referenced binding layout"
    );
    let id = payload[1..17].try_into()?;
    let state_snapshot = if active_layout {
        let state = i64::from_be_bytes(payload[17..25].try_into()?);
        ensure!(state > 0, "aggregate P has an invalid T snapshot");
        Some(state)
    } else {
        None
    };
    let rows = u64::from_be_bytes(payload[length - 8..length].try_into()?);
    let extension = &payload[length..];
    let policy = PolicyFacts::decode(extension)?;
    let policy_freshness = policy.unknown_kinds.context("missing P policy facts")?;
    ensure!(
        policy_freshness <= 0x7f && policy.encode_to_vec() == extension,
        "invalid or non-canonical P policy facts"
    );
    Ok(CompactPublication {
        id,
        state_snapshot,
        rows,
        policy_sources: policy
            .sources
            .into_iter()
            .map(PolicySource::read)
            .collect::<Result<_>>()?,
        policy_freshness,
    })
}

/// Derive L's private definition revision independently from the digests and
/// reset generation in its referenced B.
pub fn definition_revision(digests: [&[u8]; 3], reset: Option<[u8; 16]>) -> Result<[u8; 32]> {
    let mut hash = Sha256::new();
    let label = b"novarocks.mv.view-definition-revision";
    hash.update((label.len() as u64).to_be_bytes());
    hash.update(label);
    hash.update(1_u32.to_be_bytes());
    for digest in digests {
        ensure!(digest.len() == 32, "invalid B definition revision digest");
        hash.update(32_u64.to_be_bytes());
        hash.update(digest);
    }
    hash.update([u8::from(reset.is_some())]);
    if let Some(reset) = reset {
        hash.update(16_u64.to_be_bytes());
        hash.update(reset);
    }
    Ok(hash.finalize().into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_policy_sources_are_separate_from_the_standard_watermarks() {
        let mut payload = vec![7];
        payload.extend([0x11; 16]);
        payload.extend(7_u64.to_be_bytes());
        // c.n.t at snapshot 12 of main, then c.n.v version 3.
        payload.extend(b"\x0a\x25\x0a\x01c\x12\x01n\x1a\x01t\x22\x10");
        payload.extend([0xaa; 16]);
        payload.extend(b"\x2a\x08\x08\x18\x12\x04main");
        payload.extend(b"\x0a\x1d\x0a\x01c\x12\x01n\x1a\x01v\x22\x10");
        payload.extend([0xbb; 16]);
        payload.extend([0x30, 6, 0x18, 1]);
        let p = compact_publication(&payload, false).unwrap();
        assert_eq!(p.policy_freshness, 1);
        assert_eq!(p.rows, 7);
        assert!(matches!(
            &p.policy_sources[..],
            [
                SourceState::Table { snapshot_id: Some(12), reference: Some(branch), .. },
                SourceState::View { version_id: 3, .. }
            ] if branch == "main"
        ));
        payload.pop();
        assert!(compact_publication(&payload, false).is_err());
    }

    #[test]
    fn preserves_current_and_fixed_source_selections_and_empty_snapshot() {
        let summary = serde_json::json!({
            REFRESH_STATE: r#"{"view-version-id":7,"refresh-start-timestamp-ms":42,"source-states":[{"type":"table","catalog":"first","namespace":["sales"],"name":"orders","uuid":"84cdf20d-5e9f-48f6-af99-120746355e57","ref":"main"},{"type":"table","catalog":"first","namespace":["sales"],"name":"orders","uuid":"84cdf20d-5e9f-48f6-af99-120746355e57","snapshot-id":21}]}"#
        });
        let status = RefreshState::from_summary(&summary).unwrap().unwrap();
        let uuid = "84cdf20d-5e9f-48f6-af99-120746355e57";
        assert_eq!(
            status.table_snapshot("first", uuid, Some("main")).unwrap(),
            None
        );
        assert_eq!(
            status.table_snapshot("first", uuid, None).unwrap(),
            Some(21)
        );
        assert!(status.table_snapshot("second", uuid, None).is_err());
    }
}
