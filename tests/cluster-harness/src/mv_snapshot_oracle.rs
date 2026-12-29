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

mod binding;
pub use binding::{RefreshSample, publication_carrier, verify_binding, verify_sample};

use anyhow::{Context, Result, ensure};
use prost::Message;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

pub const REFRESH_STATE: &str = "refresh-state";

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct RefreshState {
    pub view_uuid: String,
    pub view_version_id: i32,
    pub refresh_start_timestamp_ms: u64,
    pub source_states: Vec<SourceState>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(
    tag = "type",
    deny_unknown_fields,
    rename_all = "snake_case",
    rename_all_fields = "kebab-case"
)]
pub enum SourceState {
    Table {
        catalog: String,
        namespace: Vec<String>,
        name: String,
        uuid: String,
        #[serde(
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        snapshot_id: Option<i64>,
        #[serde(
            rename = "ref",
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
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

fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> std::result::Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

impl RefreshState {
    pub fn from_summary(summary: &Value) -> Result<Option<Self>> {
        if summary["operation"] == "replace" {
            return Ok(None);
        }
        let Some(raw) = summary.get(REFRESH_STATE) else {
            return Ok(None);
        };
        Self::from_summary_text(
            raw.as_str()
                .context("Iceberg refresh-state is not summary text")?,
        )
        .map(Some)
    }

    pub fn from_summary_text(raw: &str) -> Result<Self> {
        let value =
            serde_json::from_str::<Self>(raw).context("invalid Iceberg refresh-state JSON")?;
        ensure!(
            value.view_version_id > 0,
            "refresh-state has invalid V version"
        );
        uuid::Uuid::parse_str(&value.view_uuid)?;
        ensure!(
            i64::try_from(value.refresh_start_timestamp_ms).is_ok(),
            "invalid refresh start"
        );
        for source in &value.source_states {
            let (catalog, namespace, name, uuid) = match source {
                SourceState::Table {
                    catalog,
                    namespace,
                    name,
                    uuid,
                    snapshot_id,
                    reference,
                } => {
                    ensure!(
                        *snapshot_id != Some(-1)
                            && reference.as_deref() != Some("")
                            && (snapshot_id.is_some() || reference.as_deref() == Some("main")),
                        "invalid ref or empty table endpoint"
                    );
                    (catalog, namespace, name, uuid)
                }
                SourceState::View {
                    catalog,
                    namespace,
                    name,
                    uuid,
                    version_id,
                } => {
                    ensure!(*version_id > 0, "invalid source view version");
                    (catalog, namespace, name, uuid)
                }
            };
            ensure!(
                !catalog.is_empty()
                    && !name.is_empty()
                    && !namespace.is_empty()
                    && namespace.iter().all(|n| !n.is_empty()),
                "invalid source name"
            );
            uuid::Uuid::parse_str(uuid)?;
        }
        value.source_set()?;
        Ok(value)
    }

    fn source_set(&self) -> Result<BTreeSet<&SourceState>> {
        let set = self.source_states.iter().collect::<BTreeSet<_>>();
        ensure!(
            set.len() == self.source_states.len(),
            "duplicate public source state"
        );
        Ok(set)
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

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompactPublication {
    pub id: [u8; 16],
    pub state_snapshot: Option<i64>,
    pub rows: u64,
    pub inputs: Vec<Option<i64>>,
    pub policy_sources: Vec<PolicySource>,
    pub policy_freshness: u32,
}

/// Compare the positions even if several inputs project to the same public fact.
pub fn ordered_inputs_sha256(inputs: &[Option<i64>]) -> Result<String> {
    Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(inputs)?)))
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum PolicySource {
    Table {
        catalog: String,
        namespace: Vec<String>,
        name: String,
        uuid: String,
        selection: Selection,
        snapshot_id: Option<i64>,
    },
    Storage {
        catalog: String,
        namespace: Vec<String>,
        name: String,
        uuid: String,
        snapshot_id: i64,
    },
    View {
        catalog: String,
        namespace: Vec<String>,
        name: String,
        uuid: String,
        version_id: i32,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum Selection {
    Current,
    Snapshot(i64),
    Branch(String),
    Tag(String),
    TimestampMillis(i64),
}

impl Selection {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let selection = Choice::decode(bytes)?;
        ensure!(selection.encode_to_vec() == bytes, "noncanonical selection");
        selection.read()
    }

    fn reference(&self, snapshot: Option<i64>) -> Result<Option<String>> {
        ensure!(
            snapshot.is_some() || *self == Self::Current,
            "only current can have an empty endpoint"
        );
        Ok(match self {
            Self::Current => Some("main".into()),
            Self::Branch(branch) => Some(branch.clone()),
            Self::Snapshot(id) => {
                ensure!(
                    Some(*id) == snapshot,
                    "fixed snapshot does not match endpoint"
                );
                None
            }
            Self::Tag(_) | Self::TimestampMillis(_) => None,
        })
    }
}

#[derive(Clone, PartialEq, Message)]
struct Choice {
    #[prost(bool, optional, tag = "1")]
    current: Option<bool>,
    #[prost(sint64, optional, tag = "2")]
    snapshot: Option<i64>,
    #[prost(string, optional, tag = "3")]
    branch: Option<String>,
    #[prost(string, optional, tag = "4")]
    tag: Option<String>,
    #[prost(sint64, optional, tag = "5")]
    millis: Option<i64>,
}

impl Choice {
    fn read(self) -> Result<Selection> {
        Ok(
            match (
                self.current,
                self.snapshot,
                self.branch,
                self.tag,
                self.millis,
            ) {
                (Some(true), None, None, None, None) => Selection::Current,
                (None, Some(id), None, None, None) => Selection::Snapshot(id),
                (None, None, Some(name), None, None) if !name.is_empty() => Selection::Branch(name),
                (None, None, None, Some(name), None) if !name.is_empty() => Selection::Tag(name),
                (None, None, None, None, Some(ms)) => Selection::TimestampMillis(ms),
                _ => anyhow::bail!("invalid selection"),
            },
        )
    }
}

#[derive(Clone, PartialEq, Message)]
struct Endpoint {
    #[prost(sint64, optional, tag = "1")]
    snapshot: Option<i64>,
    #[prost(bool, optional, tag = "2")]
    empty: Option<bool>,
}

impl Endpoint {
    fn read(self) -> Result<Option<i64>> {
        match (self.snapshot, self.empty) {
            (Some(id), None) => Ok(Some(id)),
            (None, Some(true)) => Ok(None),
            _ => anyhow::bail!("publication requires exactly one endpoint"),
        }
    }
}

#[derive(Clone, PartialEq, Message)]
struct PublicationFacts {
    #[prost(message, repeated, tag = "1")]
    inputs: Vec<Endpoint>,
    #[prost(message, optional, tag = "2")]
    policy: Option<PolicyFacts>,
}

#[derive(Clone, PartialEq, Message)]
struct PolicyFacts {
    #[prost(message, repeated, tag = "1")]
    sources: Vec<PolicyFact>,
    #[prost(uint32, optional, tag = "3")]
    unknown_kinds: Option<u32>,
}

#[derive(Clone, PartialEq, Message)]
struct PolicyFact {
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
    #[prost(message, optional, tag = "7")]
    storage: Option<Endpoint>,
}

#[derive(Clone, PartialEq, Message)]
struct PolicyTable {
    #[prost(message, optional, tag = "3")]
    selection: Option<Choice>,
    #[prost(message, optional, tag = "4")]
    endpoint: Option<Endpoint>,
}

impl PolicyFact {
    fn read(self) -> Result<PolicySource> {
        let Self {
            catalog,
            namespace,
            name,
            uuid,
            table,
            version,
            storage,
        } = self;
        ensure!(
            !catalog.is_empty() && !name.is_empty(),
            "invalid policy locator"
        );
        let uuid = uuid::Uuid::from_slice(&uuid)?.to_string();
        Ok(match (table, version, storage) {
            (Some(table), None, None) => {
                let selection = table.selection.context("missing policy choice")?.read()?;
                let snapshot_id = table.endpoint.context("missing policy endpoint")?.read()?;
                selection.reference(snapshot_id)?;
                PolicySource::Table {
                    catalog,
                    namespace,
                    name,
                    uuid,
                    selection,
                    snapshot_id,
                }
            }
            (None, None, Some(point)) => PolicySource::Storage {
                catalog,
                namespace,
                name,
                uuid,
                snapshot_id: point.read()?.context("empty storage endpoint")?,
            },
            (None, Some(version_id), None) if version_id > 0 => PolicySource::View {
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
    let (tag, length) = if active_layout { (10, 33) } else { (9, 25) };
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
    let facts = PublicationFacts::decode(extension)?;
    ensure!(
        facts.encode_to_vec() == extension,
        "non-canonical publication facts"
    );
    let inputs = facts
        .inputs
        .into_iter()
        .map(Endpoint::read)
        .collect::<Result<_>>()?;
    let policy = facts.policy.context("missing P policy facts")?;
    let policy_freshness = policy.unknown_kinds.context("missing P policy facts")?;
    ensure!(
        policy_freshness & !0x77 == 0,
        "invalid or non-canonical P policy facts"
    );
    Ok(CompactPublication {
        id,
        state_snapshot,
        rows,
        inputs,
        policy_sources: policy
            .sources
            .into_iter()
            .map(PolicyFact::read)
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
