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

//! Iceberg table_changes relation facts derived from one admitted table observation.

use crate::iceberg::spec::{SnapshotRef, TableMetadata};
use novarocks_connector_api::connector::read_stack::SchemaTableName;
use novarocks_connector_types::ConnectorError;
use novarocks_connector_types::ConnectorReadChangeWindow;

use super::column_handle::{corrupt, invalid, unsupported};
use super::{
    TableChangesFunctionHandle, TableChangesFunctionHandleParams, TableChangesReadIdentity,
};

pub(crate) fn validate_table_changes_observation(
    metadata: &TableMetadata,
    identity: TableChangesReadIdentity,
) -> Result<(), ConnectorError> {
    if metadata.uuid() != identity.table_uuid()
        || crate::read_snapshot::metadata_identity_digest(metadata).map_err(corrupt)?
            != identity.metadata_digest()
    {
        return Err(invalid(
            "iceberg table_changes differs from the original table observation",
        ));
    }
    Ok(())
}

/// Walk the exact parent chain from end (included) back to start (excluded).
/// IDs do not imply chronology. Iceberg may have expired intermediate history.
pub(crate) fn table_changes_snapshots(
    metadata: &TableMetadata,
    window: ConnectorReadChangeWindow,
) -> Result<impl Iterator<Item = Result<&SnapshotRef, ConnectorError>>, ConnectorError> {
    let start = window.from_snapshot_id();
    let end = window.to_snapshot_id();
    if start == end {
        return Err(invalid_window(
            "iceberg table_changes requires two distinct snapshot ids",
        ));
    }
    for id in [start, end] {
        if metadata.snapshot_by_id(id).is_none() {
            return Err(invalid_window(format!(
                "iceberg table_changes snapshot {id} does not exist in the observed table"
            )));
        }
    }

    let mut next_id = Some(end);
    let mut remaining = metadata.snapshots().len();
    Ok(std::iter::from_fn(move || {
        let id = next_id.take()?;
        if id == start {
            return None;
        }
        if remaining == 0 {
            return Some(Err(corrupt(
                "iceberg table_changes snapshot parent chain contains a cycle",
            )));
        }
        let Some(snapshot) = metadata.snapshot_by_id(id) else {
            return Some(Err(not_ancestor(start, end)));
        };
        let Some(parent) = snapshot.parent_snapshot_id() else {
            return Some(Err(not_ancestor(start, end)));
        };
        next_id = Some(parent);
        remaining -= 1;
        Some(Ok(snapshot))
    }))
}

fn not_ancestor(start: i64, end: i64) -> ConnectorError {
    invalid_window(format!(
        "iceberg table_changes start snapshot {start} is not a strict ancestor of end snapshot {end}"
    ))
}

#[derive(Debug)]
struct InvalidWindow(String);

impl std::fmt::Display for InvalidWindow {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for InvalidWindow {}

impl novarocks_failure_types::FailureProjection for InvalidWindow {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{FailureClass, FailureFact, connector_reason};
        FailureFact::new(
            FailureClass::Data,
            connector_reason::TABLE_FUNCTION_ARGUMENT_INVALID,
        )
    }
}

fn invalid_window(message: impl Into<String>) -> ConnectorError {
    ConnectorError::from_domain(
        novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
        InvalidWindow(message.into()),
    )
    .with_public_failure_detail()
}

pub(crate) fn bind_table_changes(
    name: &SchemaTableName,
    metadata: &TableMetadata,
    window: ConnectorReadChangeWindow,
    name_mapping_json: Option<String>,
    check_active: impl Fn() -> Result<(), ConnectorError>,
) -> Result<TableChangesFunctionHandle, ConnectorError> {
    let mut snapshots = table_changes_snapshots(metadata, window)?;
    let end = snapshots
        .next()
        .transpose()?
        .ok_or_else(|| corrupt("iceberg table_changes lost its validated end snapshot"))?;
    for snapshot in snapshots {
        check_active()?;
        snapshot?;
    }

    let end_id = end.snapshot_id();
    let schema_id = end.schema_id().ok_or_else(|| {
        unsupported(format!(
            "iceberg table_changes cannot prove the schema of end snapshot {end_id}"
        ))
    })?;
    let schema = metadata.schema_by_id(schema_id).ok_or_else(|| {
        corrupt(format!(
            "iceberg table_changes end snapshot {end_id} references absent schema {schema_id}"
        ))
    })?;
    let document =
        crate::schema_mapping::nominal_declaration::TableNominalDocument::from_metadata(metadata)?;
    check_active()?;
    let identity = TableChangesReadIdentity::try_new(
        metadata.uuid(),
        crate::read_snapshot::metadata_identity_digest(metadata).map_err(corrupt)?,
        window.from_snapshot_id(),
        end_id,
    )?;
    check_active()?;
    let schema_json = serde_json::to_string(schema.as_ref()).map_err(|error| {
        corrupt(format!(
            "iceberg table_changes schema cannot be encoded: {error}"
        ))
    })?;
    TableChangesFunctionHandle::try_new(TableChangesFunctionHandleParams {
        schema_table_name: name.clone(),
        table_schema_json: schema_json,
        name_mapping_json,
        read_identity: identity,
    })?
    .with_scalar_integer_domains(crate::scalar_integer_domain::of_schema(
        schema,
        &document.integers,
    )?)?
    .with_nominal_declarations(
        crate::schema_mapping::nominal_declaration::restrict_to_schema(schema, &document.nominals)?,
    )
}

#[cfg(test)]
mod tests;
