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

//! Artifact-free changes use the current round's complete metadata. In
//! particular neither the head's retention nor the statistics list is a
//! property of the original SQL statement.
use super::{
    CatalogOperation, CommitOperation, ConnectorError, ConnectorRequestContext,
    IcebergMetadataMaintenancePlanPayloadV1, PreparedChange, REMOVE_TABLE_STATISTICS_KIND,
    SET_CURRENT_SNAPSHOT_KIND, invalid,
};
use crate::iceberg::{TableUpdate, spec::TableMetadata};
use novarocks_connector_api::connector::{ConnectorOperationControl, EXPIRE_TABLE_VERSIONS_KIND};

#[derive(Clone, Copy)]
pub(super) enum MetadataEdit {
    Expire(i64),
    Rollback(i64),
    DropStats,
}

impl MetadataEdit {
    pub(super) fn from_payload(
        payload: &IcebergMetadataMaintenancePlanPayloadV1,
    ) -> Result<Self, ConnectorError> {
        match payload.operation_kind.as_str() {
            EXPIRE_TABLE_VERSIONS_KIND => payload
                .older_than_ms
                .map(Self::Expire)
                .ok_or_else(|| invalid("Expiration has no frozen cutoff")),
            SET_CURRENT_SNAPSHOT_KIND => payload
                .rollback_snapshot_id
                .map(Self::Rollback)
                .ok_or_else(|| invalid("Missing rollback snapshot ID")),
            REMOVE_TABLE_STATISTICS_KIND => Ok(Self::DropStats),
            _ => Err(invalid("Unknown metadata edit")),
        }
    }
    pub(super) fn operations(self) -> (CatalogOperation, CommitOperation) {
        match self {
            Self::Expire(_) => (
                CatalogOperation::ExpireSnapshots,
                CommitOperation::ExpireSnapshots,
            ),
            Self::Rollback(_) => (
                CatalogOperation::RollbackToSnapshot,
                CommitOperation::RollbackToSnapshot,
            ),
            Self::DropStats => (
                CatalogOperation::DropExtendedStats,
                CommitOperation::DropExtendedStats,
            ),
        }
    }
}

pub(super) fn require_ordinary_table(
    name: &str,
    metadata: &TableMetadata,
) -> Result<(), ConnectorError> {
    if novarocks_connector_api::connector::is_private_mv_table_name(name)
        || metadata
            .properties()
            .contains_key(crate::storage_inspector::MV_DESCRIPTOR_PACKAGE_ID_PROP)
        || crate::document_storage::keyed::view::mv_binding_root(metadata)
            .map_err(crate::document_storage::observation::keyed_read_error)?
            .is_some()
    {
        return Err(
            invalid("This procedure cannot modify materialized view storage")
                .with_public_failure_detail(),
        );
    }
    Ok(())
}

pub(super) fn rollback(
    metadata: &TableMetadata,
    snapshot_id: i64,
) -> Result<PreparedChange, ConnectorError> {
    if metadata.snapshot_by_id(snapshot_id).is_none() {
        return Err(invalid(format!(
            "Cannot roll back to unknown snapshot id: {snapshot_id}"
        ))
        .with_public_failure_detail());
    }
    let mut change = PreparedChange::default();
    let main = metadata.refs().get("main");
    if main.is_none_or(|current| current.snapshot_id != snapshot_id) {
        // Staging derives the main ref requirement from this same base.
        // A target need not be an ancestor of the current snapshot.
        change.updates.push(TableUpdate::SetSnapshotRef {
            ref_name: "main".into(),
            reference: crate::ref_snapshot::moved_reference(main, snapshot_id, true),
        });
    }
    Ok(change)
}

pub(super) fn drop_statistics(
    metadata: &TableMetadata,
    context: &ConnectorRequestContext,
) -> Result<PreparedChange, ConnectorError> {
    let mut change = PreparedChange::default();
    for file in metadata.statistics_iter() {
        context.check_active()?;
        change.updates.push(TableUpdate::RemoveStatistics {
            snapshot_id: file.snapshot_id,
        });
    }
    Ok(change)
}
