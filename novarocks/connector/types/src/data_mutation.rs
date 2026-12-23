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

//! Immutable data-mutation operation, plan, and receipt facts.
use std::sync::Arc;

use sha2::{Digest, Sha256};

use crate::{
    CatalogConnectorBinding, ConnectorError, ConnectorErrorKind, ConnectorMutationOperationId,
    ConnectorTableHandle, LocalConnectorBindingEpoch, LocalConnectorBindingKey,
};

pub const CONNECTOR_DATA_MUTATION_CONTRACT_VERSION: u16 = 5;
pub const MAX_CONNECTOR_DATA_MUTATION_TARGET_REF_BYTES: usize = 256;

const REQUEST_DIGEST_DOMAIN: &[u8] = b"novarocks.connector-data-mutation.request.v1\0";

pub const REGISTER_EXISTING_FILES_KIND: &str = "register-existing-files";
pub const TRUNCATE_KIND: &str = "truncate";
pub const DELETE_KIND: &str = "delete";
/// Storage format requested by ALTER TABLE EXECUTE add_files.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorAddFilesFormat {
    Orc,
    Parquet,
    Avro,
}

impl ConnectorAddFilesFormat {
    const fn digest_tag(self) -> u8 {
        match self {
            Self::Orc => 1,
            Self::Parquet => 2,
            Self::Avro => 3,
        }
    }
}

/// The declared directory traversal policy for ADD FILES.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ConnectorAddFilesRecursion {
    Include,
    Skip,
    #[default]
    Fail,
}

impl ConnectorAddFilesRecursion {
    const fn digest_tag(self) -> u8 {
        match self {
            Self::Include => 1,
            Self::Skip => 2,
            Self::Fail => 3,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorDeleteCondition {
    AllRows,
    SealedPredicate { digest: [u8; 32] },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectorDataMutationOperation {
    RegisterExistingFiles {
        table: ConnectorTableHandle,
        location: Option<Arc<str>>,
        format: Option<ConnectorAddFilesFormat>,
        recursion: ConnectorAddFilesRecursion,
    },
    /// Metadata DELETE targets the main branch.
    DeleteByCondition {
        table: ConnectorTableHandle,
        condition: ConnectorDeleteCondition,
    },
    /// SQL TRUNCATE TABLE. The target is the table's main branch.
    TruncateMain { table: ConnectorTableHandle },
    /// Legacy full-ref deletion, including an explicit @main target.
    Truncate {
        table: ConnectorTableHandle,
        target_ref: Arc<str>,
    },
}

impl ConnectorDataMutationOperation {
    pub fn register_existing_files(
        table: ConnectorTableHandle,
        location: Option<Arc<str>>,
        format: Option<ConnectorAddFilesFormat>,
        recursion: ConnectorAddFilesRecursion,
    ) -> Self {
        Self::RegisterExistingFiles {
            table,
            location,
            format,
            recursion,
        }
    }

    pub fn truncate_main(table: ConnectorTableHandle) -> Self {
        Self::TruncateMain { table }
    }

    pub fn truncate(
        table: ConnectorTableHandle,
        target_ref: impl Into<Arc<str>>,
    ) -> Result<Self, ConnectorError> {
        let operation = Self::Truncate {
            table,
            target_ref: target_ref.into(),
        };
        operation.validate()?;
        Ok(operation)
    }

    pub const fn kind(&self) -> &'static str {
        match self {
            Self::RegisterExistingFiles { .. } => REGISTER_EXISTING_FILES_KIND,
            Self::DeleteByCondition { .. } => DELETE_KIND,
            Self::TruncateMain { .. } | Self::Truncate { .. } => TRUNCATE_KIND,
        }
    }

    pub const fn table(&self) -> &ConnectorTableHandle {
        match self {
            Self::RegisterExistingFiles { table, .. }
            | Self::TruncateMain { table }
            | Self::Truncate { table, .. }
            | Self::DeleteByCondition { table, .. } => table,
        }
    }

    pub fn validate(&self) -> Result<(), ConnectorError> {
        match self {
            Self::RegisterExistingFiles { .. }
            | Self::TruncateMain { .. }
            | Self::DeleteByCondition { .. } => Ok(()),
            Self::Truncate { target_ref, .. } => validate_bounded_text(
                target_ref,
                MAX_CONNECTOR_DATA_MUTATION_TARGET_REF_BYTES,
                "connector data mutation target ref",
            ),
        }
    }

    pub fn validate_for_owner(
        &self,
        owner: &LocalConnectorBindingKey,
    ) -> Result<(), ConnectorError> {
        self.validate()?;
        if self.table().owner() != &owner.catalog_name {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "connector data mutation table handle does not match the exact owner",
            ));
        }
        Ok(())
    }

    fn digest_into(&self, hasher: &mut Sha256) {
        digest_bytes(hasher, self.kind().as_bytes());
        digest_bytes(hasher, self.table().owner().as_str().as_bytes());
        digest_bytes(hasher, self.table().payload());
        match self {
            Self::RegisterExistingFiles {
                location,
                format,
                recursion,
                ..
            } => {
                hasher.update([u8::from(location.is_some())]);
                if let Some(location) = location {
                    digest_bytes(hasher, location.as_bytes());
                }
                hasher.update([format.map_or(0, ConnectorAddFilesFormat::digest_tag)]);
                hasher.update([recursion.digest_tag()]);
            }
            Self::TruncateMain { .. } => {
                // SQL TRUNCATE and legacy full-ref deletion have distinct intents.
                digest_bytes(hasher, b"main");
                digest_bytes(hasher, b"truncate-main");
            }
            Self::Truncate { target_ref, .. } => digest_bytes(hasher, target_ref.as_bytes()),
            Self::DeleteByCondition { condition, .. } => match condition {
                ConnectorDeleteCondition::AllRows => hasher.update([0]),
                ConnectorDeleteCondition::SealedPredicate { digest } => {
                    hasher.update([1]);
                    hasher.update(digest);
                }
            },
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ConnectorDataMutationPlanSummary {
    file_count: u32,
    row_count: u64,
    total_bytes: u64,
}

impl ConnectorDataMutationPlanSummary {
    pub const fn new(file_count: u32, row_count: u64, total_bytes: u64) -> Self {
        Self {
            file_count,
            row_count,
            total_bytes,
        }
    }

    pub const fn file_count(self) -> u32 {
        self.file_count
    }

    pub const fn row_count(self) -> u64 {
        self.row_count
    }

    pub const fn total_bytes(self) -> u64 {
        self.total_bytes
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorDataMutationPlanFacts {
    owner: LocalConnectorBindingKey,
    operation_id: ConnectorMutationOperationId,
    operation_kind: Arc<str>,
    request_digest: [u8; 32],
    state_digest: [u8; 32],
    summary: ConnectorDataMutationPlanSummary,
    plan_digest: [u8; 32],
}

impl ConnectorDataMutationPlanFacts {
    /// Bind the provider's digest and summary to the frozen request identity.
    pub fn new(
        operation_id: ConnectorMutationOperationId,
        owner: &LocalConnectorBindingKey,
        operation: &ConnectorDataMutationOperation,
        request_digest: [u8; 32],
        state_digest: [u8; 32],
        summary: ConnectorDataMutationPlanSummary,
        plan_digest: [u8; 32],
    ) -> Self {
        let operation_kind = Arc::from(operation.kind());
        Self {
            owner: owner.clone(),
            operation_id,
            operation_kind,
            request_digest,
            state_digest,
            summary,
            plan_digest,
        }
    }

    pub fn owner(&self) -> &LocalConnectorBindingKey {
        &self.owner
    }

    pub const fn operation_id(&self) -> ConnectorMutationOperationId {
        self.operation_id
    }

    pub fn operation_kind(&self) -> &str {
        &self.operation_kind
    }

    pub const fn request_digest(&self) -> [u8; 32] {
        self.request_digest
    }

    pub const fn state_digest(&self) -> [u8; 32] {
        self.state_digest
    }

    pub const fn summary(&self) -> ConnectorDataMutationPlanSummary {
        self.summary
    }

    pub const fn plan_digest(&self) -> [u8; 32] {
        self.plan_digest
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorDataMutationReceipt {
    deleted_rows: Option<u64>,
    descriptor: CatalogConnectorBinding,
    incarnation: LocalConnectorBindingEpoch,
    operation_id: ConnectorMutationOperationId,
    operation_kind: Arc<str>,
    request_digest: [u8; 32],
    plan_digest: [u8; 32],
    state_digest: [u8; 32],
    summary: ConnectorDataMutationPlanSummary,
}

impl ConnectorDataMutationReceipt {
    pub fn try_new(
        descriptor: CatalogConnectorBinding,
        incarnation: LocalConnectorBindingEpoch,
        operation_id: ConnectorMutationOperationId,
        operation_kind: impl Into<Arc<str>>,
        request_digest: [u8; 32],
        plan_digest: [u8; 32],
        state_digest: [u8; 32],
        summary: ConnectorDataMutationPlanSummary,
    ) -> Result<Self, ConnectorError> {
        let operation_kind = operation_kind.into();
        validate_data_mutation_operation_kind(&operation_kind)?;
        Ok(Self {
            deleted_rows: None,
            descriptor,
            incarnation,
            operation_id,
            operation_kind,
            request_digest,
            plan_digest,
            state_digest,
            summary,
        })
    }

    pub fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }

    pub const fn incarnation(&self) -> LocalConnectorBindingEpoch {
        self.incarnation
    }

    pub const fn operation_id(&self) -> ConnectorMutationOperationId {
        self.operation_id
    }

    pub fn operation_kind(&self) -> &str {
        &self.operation_kind
    }

    pub const fn request_digest(&self) -> [u8; 32] {
        self.request_digest
    }

    pub const fn plan_digest(&self) -> [u8; 32] {
        self.plan_digest
    }

    pub const fn state_digest(&self) -> [u8; 32] {
        self.state_digest
    }

    pub const fn summary(&self) -> ConnectorDataMutationPlanSummary {
        self.summary
    }

    pub const fn deleted_rows(&self) -> Option<u64> {
        self.deleted_rows
    }

    pub fn try_with_deleted_rows(
        mut self,
        deleted_rows: Option<u64>,
    ) -> Result<Self, ConnectorError> {
        self.deleted_rows = deleted_rows;
        self.validate()?;
        Ok(self)
    }

    pub fn validate(&self) -> Result<(), ConnectorError> {
        validate_data_mutation_operation_kind(&self.operation_kind)?;
        if let Some(rows) = self.deleted_rows
            && (self.operation_kind.as_ref() != DELETE_KIND || i64::try_from(rows).is_err())
        {
            return Err(corrupt(
                "connector data mutation receipt has an invalid delete count",
            ));
        }
        Ok(())
    }
}

pub fn data_mutation_request_digest(
    operation_id: ConnectorMutationOperationId,
    owner: &LocalConnectorBindingKey,
    operation: &ConnectorDataMutationOperation,
) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(REQUEST_DIGEST_DOMAIN);
    hasher.update(CONNECTOR_DATA_MUTATION_CONTRACT_VERSION.to_be_bytes());
    hasher.update(operation_id.to_bytes());
    digest_bytes(&mut hasher, owner.catalog_name.as_str().as_bytes());
    hasher.update(owner.incarnation.to_bytes());
    operation.digest_into(&mut hasher);
    hasher.finalize().into()
}

fn corrupt(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::CorruptData, message)
}

fn digest_bytes(hasher: &mut Sha256, value: &[u8]) {
    hasher.update((value.len() as u64).to_be_bytes());
    hasher.update(value);
}

fn validate_bounded_text(value: &str, max: usize, field: &str) -> Result<(), ConnectorError> {
    if value.is_empty() {
        return Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            format!("{field} must not be empty"),
        ));
    }
    if value.len() > max {
        return Err(ConnectorError::new(
            ConnectorErrorKind::ResourceExhausted,
            format!("{field} exceeds the hard limit"),
        ));
    }
    Ok(())
}

pub fn validate_data_mutation_operation_kind(kind: &str) -> Result<(), ConnectorError> {
    if matches!(
        kind,
        REGISTER_EXISTING_FILES_KIND | TRUNCATE_KIND | DELETE_KIND
    ) {
        Ok(())
    } else {
        Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "unsupported connector data mutation operation kind",
        ))
    }
}
