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

use std::{collections::BTreeMap, sync::Arc};

use super::document::invalid;
use super::{
    ConnectorDocumentManagementAdmission, ConnectorDocumentManagementOperation, ConnectorMarkerKey,
    ConnectorSnapshotRecord, DocumentIdentity, KeyedCreate,
};
use crate::connector::{
    ConnectorColumnDefinition, ConnectorCommittedPartitioning, ConnectorCommittedVersion,
    ConnectorError, ConnectorMutationOperationId, ConnectorPreparedCreateFieldBinding,
    ConnectorProcessLocalPayload, ConnectorStagedMvStorageProperties,
};
use bytes::Bytes;

pub const MV_RESULT_DOCUMENT_OWNER: &str = "novarocks.mv";
pub const MV_STORAGE_RESET_RECORD_NAME: &str = "storage-reset";
const TABLE_PREFIX: &str = "__novarocks_mv_storage_";

pub fn mv_storage_table_name(operation: ConnectorMutationOperationId) -> String {
    format!(
        "{TABLE_PREFIX}{}",
        uuid::Uuid::from_bytes(operation.to_bytes()).simple()
    )
}

pub fn is_mv_storage_table_name(table: &str) -> bool {
    table
        .get(..TABLE_PREFIX.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(TABLE_PREFIX))
}

pub fn is_private_mv_table_name(table: &str) -> bool {
    is_mv_storage_table_name(table) || super::is_aggregate_state_table_name(table)
}

/// The original single-table reset base. The object and operation are supplied
/// by the existing publication admission; the other facts are from its S.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorMvStorageResetBase {
    pub admission: ConnectorDocumentManagementAdmission,
    pub metadata: ConnectorCommittedVersion,
    pub root: DocumentIdentity,
}

impl ConnectorMvStorageResetBase {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        self.admission.validate()?;
        self.metadata.validate()?;
        if self.admission.operation() != ConnectorDocumentManagementOperation::Publication
            || self.admission.expected_object_id().is_none()
        {
            return Err(invalid(
                "MV storage reset requires its exact publication admission",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ConnectorMvStorageResetDefinition {
    pub columns: Vec<ConnectorColumnDefinition>,
    pub storage: Arc<ConnectorStagedMvStorageProperties>,
    /// An ordered replacement identity sort. None rebinds the current sort.
    pub sort_columns: Option<Vec<Option<String>>>,
}

#[derive(Clone, Debug)]
pub struct ConnectorPreparedMvStorageReset(Arc<MvStorageResetPreview>);

#[derive(Debug)]
struct MvStorageResetPreview {
    base: ConnectorMvStorageResetBase,
    fields: Vec<ConnectorPreparedCreateFieldBinding>,
    partitioning: ConnectorCommittedPartitioning,
    payload: ConnectorProcessLocalPayload,
}

impl PartialEq for ConnectorPreparedMvStorageReset {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for ConnectorPreparedMvStorageReset {}

impl ConnectorPreparedMvStorageReset {
    pub fn try_new(
        base: ConnectorMvStorageResetBase,
        fields: Vec<ConnectorPreparedCreateFieldBinding>,
        partitioning: ConnectorCommittedPartitioning,
        payload: ConnectorProcessLocalPayload,
    ) -> Result<Self, ConnectorError> {
        base.validate()?;
        partitioning.validate()?;
        payload.validate_owner(base.admission.owner())?;
        Ok(Self(Arc::new(MvStorageResetPreview {
            base,
            fields,
            partitioning,
            payload,
        })))
    }

    pub fn base(&self) -> &ConnectorMvStorageResetBase {
        &self.0.base
    }
    pub fn fields(&self) -> &[ConnectorPreparedCreateFieldBinding] {
        &self.0.fields
    }
    pub fn partitioning(&self) -> &ConnectorCommittedPartitioning {
        &self.0.partitioning
    }
    pub fn payload(&self) -> &ConnectorProcessLocalPayload {
        &self.0.payload
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeyedMvStorageReset {
    pub layout: ConnectorPreparedMvStorageReset,
    pub documents: KeyedCreate,
    /// Only markers the caller resolved in this same original observation.
    pub resolved_markers: BTreeMap<ConnectorMarkerKey, DocumentIdentity>,
}

impl KeyedMvStorageReset {
    pub(super) fn validate(&self) -> Result<(), ConnectorError> {
        self.layout.base().validate()?;
        self.documents.validate()?;
        for marker in self.resolved_markers.keys() {
            marker.validate()?;
            if marker.owner != MV_RESULT_DOCUMENT_OWNER {
                return Err(invalid(
                    "MV storage reset cannot remove another owner's marker",
                ));
            }
        }
        let Some(root) = self.documents.roots.get(MV_RESULT_DOCUMENT_OWNER) else {
            return Err(invalid(
                "MV storage reset requires a replacement binding root",
            ));
        };
        if *root == self.layout.base().root
            || self.documents.roots.len() != 1
            || !self.documents.versions.iter().any(|version| {
                version.owner() == MV_RESULT_DOCUMENT_OWNER
                    && version.name() == "binding"
                    && version.format().owner() == MV_RESULT_DOCUMENT_OWNER
                    && version.format().name() == "binding"
                    && version.identity() == *root
            })
            || self
                .documents
                .slots
                .keys()
                .any(|slot| slot.owner != MV_RESULT_DOCUMENT_OWNER)
        {
            return Err(invalid(
                "MV storage reset must supply one new result binding",
            ));
        }
        Ok(())
    }

    pub fn record(&self) -> Result<ConnectorSnapshotRecord, ConnectorError> {
        self.validate()?;
        Ok(ConnectorSnapshotRecord {
            owner: MV_RESULT_DOCUMENT_OWNER.into(),
            name: MV_STORAGE_RESET_RECORD_NAME.into(),
            binding: self.documents.roots.get(MV_RESULT_DOCUMENT_OWNER).copied(),
            payload: Bytes::new(),
        })
    }
}
