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

//! Iceberg's standard materialized view refresh-state snapshot summary.
// Design: ADR-0305 (docs/adr/ADR-0305-iceberg-mv-publication-and-query-freshness.md)

use novarocks_connector_api::connector::{
    ConnectorMvRefreshState, ConnectorMvSourceName, ConnectorMvSourceState,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, value::RawValue};
use uuid::Uuid;

pub(crate) const SUMMARY_KEY: &str = "refresh-state";

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
struct RefreshState<S> {
    view_uuid: Uuid,
    view_version_id: i32,
    refresh_start_timestamp_ms: i64,
    source_states: Vec<S>,
}

#[derive(Deserialize, Serialize)]
struct SourceName {
    catalog: String,
    namespace: Vec<String>,
    name: String,
    uuid: Uuid,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
enum Source {
    Table {
        #[serde(flatten)]
        name: SourceName,
        #[serde(
            rename = "snapshot-id",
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
        #[serde(flatten)]
        name: SourceName,
        #[serde(rename = "version-id")]
        version_id: i32,
    },
}

fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}

impl From<SourceName> for ConnectorMvSourceName {
    fn from(value: SourceName) -> Self {
        Self {
            catalog: value.catalog,
            namespace: value.namespace,
            name: value.name,
            uuid: value.uuid,
        }
    }
}

impl From<&ConnectorMvSourceName> for SourceName {
    fn from(value: &ConnectorMvSourceName) -> Self {
        Self {
            catalog: value.catalog.clone(),
            namespace: value.namespace.clone(),
            name: value.name.clone(),
            uuid: value.uuid,
        }
    }
}

impl From<Source> for ConnectorMvSourceState {
    fn from(value: Source) -> Self {
        match value {
            Source::Table {
                name,
                snapshot_id,
                reference,
            } => Self::Table {
                source: name.into(),
                snapshot_id,
                reference,
            },
            Source::View { name, version_id } => Self::View {
                source: name.into(),
                version_id,
            },
        }
    }
}

fn corrupt(message: impl std::fmt::Display) -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::CorruptData,
        format!("invalid Iceberg refresh-state: {message}"),
    )
}

pub(crate) fn decode(value: &str) -> Result<ConnectorMvRefreshState, ConnectorError> {
    #[derive(Deserialize)]
    struct SourceType {
        r#type: String,
    }
    let decoded: RefreshState<Box<RawValue>> = serde_json::from_str(value).map_err(corrupt)?;
    let refresh_start_timestamp_ms = u64::try_from(decoded.refresh_start_timestamp_ms)
        .map_err(|_| corrupt("refresh-start-timestamp-ms is before the Unix epoch"))?;
    let source_states = decoded
        .source_states
        .into_iter()
        .map(|source| {
            let SourceType {
                r#type: source_type,
            } = serde_json::from_str(source.get()).map_err(corrupt)?;
            match source_type.as_str() {
                "table" | "view" => serde_json::from_str::<Source>(source.get())
                    .map(ConnectorMvSourceState::from)
                    .map_err(corrupt),
                _ => Ok(ConnectorMvSourceState::Unrecognized { source_type }),
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ConnectorMvRefreshState {
        view_uuid: decoded.view_uuid,
        view_version_id: decoded.view_version_id,
        refresh_start_timestamp_ms,
        source_states,
    })
}

pub(crate) fn encode(value: &ConnectorMvRefreshState) -> Result<String, ConnectorError> {
    let invalid = |message| ConnectorError::new(ConnectorErrorKind::InvalidRequest, message);
    let refresh_start_timestamp_ms = i64::try_from(value.refresh_start_timestamp_ms)
        .map_err(|_| invalid("Iceberg refresh-start-timestamp-ms exceeds a signed long"))?;
    let mut ordered = value.source_states.iter().collect::<Vec<_>>();
    ordered.sort_unstable();
    let source_states = ordered
        .into_iter()
        .map(|source| match source {
            ConnectorMvSourceState::Table {
                source,
                snapshot_id,
                reference,
            } => Ok(Source::Table {
                name: source.into(),
                snapshot_id: *snapshot_id,
                reference: reference.clone(),
            }),
            ConnectorMvSourceState::View { source, version_id } => Ok(Source::View {
                name: source.into(),
                version_id: *version_id,
            }),
            ConnectorMvSourceState::Unrecognized { .. } => Err(invalid(
                "cannot publish an unrecognized Iceberg refresh-state source type",
            )),
        })
        .collect::<Result<Vec<_>, _>>()?;
    serde_json::to_string(&RefreshState {
        view_uuid: value.view_uuid,
        view_version_id: value.view_version_id,
        refresh_start_timestamp_ms,
        source_states,
    })
    .map_err(|error| ConnectorError::new(ConnectorErrorKind::Internal, error.to_string()))
}

/// Keep every other field, including extensions and source array order, intact.
pub(crate) fn replace_version(raw: &str, version_id: i32) -> Result<String, ConnectorError> {
    let mut state: serde_json::Map<String, Value> = serde_json::from_str(raw).map_err(corrupt)?;
    state.insert("view-version-id".into(), version_id.into());
    serde_json::to_string(&state)
        .map_err(|error| ConnectorError::new(ConnectorErrorKind::Internal, error.to_string()))
}

#[cfg(test)]
mod tests;
