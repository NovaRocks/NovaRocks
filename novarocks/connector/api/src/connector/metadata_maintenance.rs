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

//! FE-only connector-neutral metadata maintenance contract.
//! Design: ADR-0028 (docs/adr/ADR-0028-connector-metadata-maintenance-control-contract.md)

use std::fmt;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use sha2::{Digest, Sha256};

use super::{
    CatalogConnectorBinding, CatalogName, ConnectorControlRuntimeId, ConnectorError,
    ConnectorErrorKind, ConnectorMaintenanceRetention, ConnectorMetadata,
    ConnectorMutationOperationId, ConnectorRequestContext, ConnectorTableHandle,
    ExternalMutationEvidence, ExternalMutationOutcome, LocalConnectorBindingEpoch,
    LocalConnectorBindingKey,
};

/// Pure fixed backing of the original Connector metadata action factory.
/// It contains no selected dependency, runtime lease, or admission authority.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConnectorMetadataMaintenanceIoGeometry {
    max_concurrent_io: std::num::NonZeroUsize,
    metadata_bytes: std::num::NonZeroU64,
    initial_owned_bytes: std::num::NonZeroU64,
}
impl ConnectorMetadataMaintenanceIoGeometry {
    pub const fn new(
        max_concurrent_io: std::num::NonZeroUsize,
        metadata_bytes: std::num::NonZeroU64,
        initial_owned_bytes: std::num::NonZeroU64,
    ) -> Self {
        Self {
            max_concurrent_io,
            metadata_bytes,
            initial_owned_bytes,
        }
    }
    pub fn max_concurrent_io(&self) -> std::num::NonZeroUsize {
        self.max_concurrent_io
    }
    pub fn metadata_bytes(&self) -> std::num::NonZeroU64 {
        self.metadata_bytes
    }
    pub fn initial_owned_bytes(&self) -> std::num::NonZeroU64 {
        self.initial_owned_bytes
    }
}

/// The same factory geometry with the exact running generation's original
/// selected dependencies. This is admission input, never a grant.
#[derive(Clone)]
pub struct ConnectorMetadataMaintenanceIoProfile {
    geometry: ConnectorMetadataMaintenanceIoGeometry,
    initial_dependencies: std::sync::Arc<[novarocks_resource_api::SharedDependency]>,
}
impl ConnectorMetadataMaintenanceIoProfile {
    pub fn try_new(
        max_concurrent_io: std::num::NonZeroUsize,
        metadata_bytes: std::num::NonZeroU64,
        initial_owned_bytes: std::num::NonZeroU64,
        initial_dependencies: Vec<novarocks_resource_api::SharedDependency>,
    ) -> Result<Self, ConnectorError> {
        Self::from_geometry(
            ConnectorMetadataMaintenanceIoGeometry::new(
                max_concurrent_io,
                metadata_bytes,
                initial_owned_bytes,
            ),
            initial_dependencies,
        )
    }
    pub fn from_geometry(
        geometry: ConnectorMetadataMaintenanceIoGeometry,
        initial_dependencies: Vec<novarocks_resource_api::SharedDependency>,
    ) -> Result<Self, ConnectorError> {
        if initial_dependencies.is_empty()
            || initial_dependencies
                .iter()
                .enumerate()
                .any(|(i, f)| initial_dependencies[..i].contains(f))
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "metadata I/O profile requires distinct original route facts",
            ));
        }
        Ok(Self {
            geometry,
            initial_dependencies: initial_dependencies.into(),
        })
    }
    pub fn geometry(&self) -> &ConnectorMetadataMaintenanceIoGeometry {
        &self.geometry
    }
    pub fn max_concurrent_io(&self) -> std::num::NonZeroUsize {
        self.geometry.max_concurrent_io()
    }
    pub fn metadata_bytes(&self) -> std::num::NonZeroU64 {
        self.geometry.metadata_bytes()
    }
    pub fn initial_owned_bytes(&self) -> std::num::NonZeroU64 {
        self.geometry.initial_owned_bytes()
    }
    pub fn initial_dependencies(&self) -> &[novarocks_resource_api::SharedDependency] {
        &self.initial_dependencies
    }
}

pub const CONNECTOR_METADATA_MAINTENANCE_CONTRACT_VERSION: u16 = 2;
pub const MAX_CONNECTOR_METADATA_MAINTENANCE_CONNECTOR_PAYLOAD_BYTES: usize = 64 * 1024;
pub const MAX_CONNECTOR_METADATA_MAINTENANCE_MARKER_BYTES: usize = 16 * 1024;

const REQUEST_DOMAIN: &[u8] = b"novarocks.connector-metadata-maintenance.request.v2\0";
const PLAN_DOMAIN: &[u8] = b"novarocks.connector-metadata-maintenance.plan.v2\0";
const RECEIPT_DOMAIN: &[u8] = b"novarocks.connector-metadata-maintenance.receipt.v2\0";

pub const REWRITE_METADATA_LAYOUT_KIND: &str = "rewrite-metadata-layout";
pub const EXPIRE_TABLE_VERSIONS_KIND: &str = "expire-table-versions";
pub const SET_CURRENT_SNAPSHOT_KIND: &str = "set-current-snapshot";
pub const REMOVE_TABLE_STATISTICS_KIND: &str = "remove-table-statistics";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConnectorExpireSnapshotsExecute {
    pub retention: ConnectorMaintenanceRetention,
    pub clean_expired_metadata: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorMvStorageRole {
    Result,
    AggregateState,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorMvMaintenanceTarget {
    pub role: ConnectorMvStorageRole,
    pub object: super::ConnectorTableObjectId,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectorExpiryPurpose {
    Sql {
        older_than_ms: i64,
        retain_last: Option<u32>,
        execute: ConnectorExpireSnapshotsExecute,
        mv_target: Option<ConnectorMvMaintenanceTarget>,
    },
    Refresh {
        target: ConnectorMvMaintenanceTarget,
        older_than_ms: i64,
        max_snapshots_to_expire: u32,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConnectorRefreshSnapshotExpiryPolicy {
    pub retention_ms: i64,
    pub max_snapshots_to_expire: u32,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectorMetadataMaintenanceOperation {
    SetCurrentSnapshot {
        table: ConnectorTableHandle,
        snapshot_id: i64,
    },
    RemoveTableStatistics {
        table: ConnectorTableHandle,
    },
    RewriteMetadataLayout {
        table: ConnectorTableHandle,
        mv_target: Option<ConnectorMvMaintenanceTarget>,
    },
    ExpireTableVersions {
        table: ConnectorTableHandle,
        purpose: ConnectorExpiryPurpose,
    },
}

impl ConnectorMetadataMaintenanceOperation {
    pub fn optimize_manifests(table: ConnectorTableHandle) -> Self {
        Self::RewriteMetadataLayout {
            table,
            mv_target: None,
        }
    }

    pub fn expire_snapshots(
        table: ConnectorTableHandle,
        older_than_ms: i64,
        retain_last: Option<u32>,
        inputs: ConnectorExpireSnapshotsExecute,
    ) -> Result<Self, ConnectorError> {
        let value = Self::ExpireTableVersions {
            table,
            purpose: ConnectorExpiryPurpose::Sql {
                older_than_ms,
                retain_last,
                execute: inputs,
                mv_target: None,
            },
        };
        value.validate()?;
        Ok(value)
    }

    pub fn refresh_snapshot_expiry(
        table: ConnectorTableHandle,
        target: ConnectorMvMaintenanceTarget,
        older_than_ms: i64,
        max_snapshots_to_expire: u32,
    ) -> Result<Self, ConnectorError> {
        let value = Self::ExpireTableVersions {
            table,
            purpose: ConnectorExpiryPurpose::Refresh {
                target,
                older_than_ms,
                max_snapshots_to_expire,
            },
        };
        value.validate()?;
        Ok(value)
    }

    pub fn try_with_mv_target(
        mut self,
        target: ConnectorMvMaintenanceTarget,
    ) -> Result<Self, ConnectorError> {
        match &mut self {
            Self::SetCurrentSnapshot { .. } | Self::RemoveTableStatistics { .. } => {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "Snapshot recovery and statistics removal require an ordinary table",
                ));
            }
            Self::RewriteMetadataLayout { mv_target, .. }
            | Self::ExpireTableVersions {
                purpose: ConnectorExpiryPurpose::Sql { mv_target, .. },
                ..
            } => *mv_target = Some(target),
            Self::ExpireTableVersions {
                purpose:
                    ConnectorExpiryPurpose::Refresh {
                        target: current, ..
                    },
                ..
            } => *current = target,
        }
        Ok(self)
    }

    pub fn mv_target(&self) -> Option<&ConnectorMvMaintenanceTarget> {
        match self {
            Self::RewriteMetadataLayout { mv_target, .. }
            | Self::ExpireTableVersions {
                purpose: ConnectorExpiryPurpose::Sql { mv_target, .. },
                ..
            } => mv_target.as_ref(),
            Self::ExpireTableVersions {
                purpose: ConnectorExpiryPurpose::Refresh { target, .. },
                ..
            } => Some(target),
            Self::SetCurrentSnapshot { .. } | Self::RemoveTableStatistics { .. } => None,
        }
    }

    pub const fn kind(&self) -> &'static str {
        match self {
            Self::RewriteMetadataLayout { .. } => REWRITE_METADATA_LAYOUT_KIND,
            Self::SetCurrentSnapshot { .. } => SET_CURRENT_SNAPSHOT_KIND,
            Self::RemoveTableStatistics { .. } => REMOVE_TABLE_STATISTICS_KIND,
            Self::ExpireTableVersions { .. } => EXPIRE_TABLE_VERSIONS_KIND,
        }
    }

    pub const fn table(&self) -> &ConnectorTableHandle {
        match self {
            Self::SetCurrentSnapshot { table, .. }
            | Self::RemoveTableStatistics { table }
            | Self::RewriteMetadataLayout { table, .. }
            | Self::ExpireTableVersions { table, .. } => table,
        }
    }

    pub fn validate(&self) -> Result<(), ConnectorError> {
        if let Self::ExpireTableVersions { purpose, .. } = self {
            match purpose {
                ConnectorExpiryPurpose::Sql {
                    retain_last: Some(0),
                    ..
                } => {
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::InvalidRequest,
                        "expire table versions retain_last must be positive",
                    ));
                }
                ConnectorExpiryPurpose::Refresh {
                    older_than_ms,
                    max_snapshots_to_expire,
                    ..
                } if *older_than_ms < 0
                    || !(1..=i32::MAX as u32).contains(max_snapshots_to_expire) =>
                {
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::InvalidRequest,
                        "refresh expiry requires a nonnegative cutoff and positive integer batch size",
                    ));
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn digest_into(&self, hash: &mut Sha256) {
        digest_bytes(hash, self.kind().as_bytes());
        digest_bytes(hash, self.table().owner().as_str().as_bytes());
        digest_bytes(hash, self.table().payload());
        if let Some(target) = self.mv_target() {
            hash.update(b"mv-storage");
            hash.update([match target.role {
                ConnectorMvStorageRole::Result => 1,
                ConnectorMvStorageRole::AggregateState => 2,
            }]);
            digest_bytes(hash, target.object.as_bytes());
        }
        match self {
            Self::ExpireTableVersions {
                purpose:
                    ConnectorExpiryPurpose::Sql {
                        older_than_ms,
                        retain_last,
                        execute,
                        ..
                    },
                ..
            } => {
                hash.update(older_than_ms.to_be_bytes());
                hash.update([1]);
                hash.update(retain_last.unwrap_or_default().to_be_bytes());
                hash.update([u8::from(retain_last.is_some())]);
                hash.update([1, u8::from(execute.clean_expired_metadata)]);
                execute.retention.digest_into(hash);
            }
            Self::ExpireTableVersions {
                purpose:
                    ConnectorExpiryPurpose::Refresh {
                        older_than_ms,
                        max_snapshots_to_expire,
                        ..
                    },
                ..
            } => {
                hash.update(b"refresh-snapshot-expiry");
                hash.update(older_than_ms.to_be_bytes());
                hash.update(max_snapshots_to_expire.to_be_bytes());
            }
            Self::RewriteMetadataLayout { .. } => hash.update([1]),
            Self::SetCurrentSnapshot { snapshot_id, .. } => hash.update(snapshot_id.to_be_bytes()),
            Self::RemoveTableStatistics { .. } => {}
        }
    }
}

#[derive(Clone)]
pub struct ConnectorMetadataMaintenancePlanningRequest {
    operation_id: ConnectorMutationOperationId,
    owner: LocalConnectorBindingKey,
    operation: ConnectorMetadataMaintenanceOperation,
    request_digest: [u8; 32],
    pub context: ConnectorRequestContext,
}

impl ConnectorMetadataMaintenancePlanningRequest {
    pub fn try_new(
        operation_id: ConnectorMutationOperationId,
        owner: LocalConnectorBindingKey,
        operation: ConnectorMetadataMaintenanceOperation,
        context: ConnectorRequestContext,
    ) -> Result<Self, ConnectorError> {
        operation.validate()?;
        if operation.table().owner() != &owner.catalog_name {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "metadata maintenance table handle does not match exact owner",
            ));
        }
        let request_digest = request_digest(operation_id, &owner, &operation);
        Ok(Self {
            operation_id,
            owner,
            operation,
            request_digest,
            context,
        })
    }
    pub const fn operation_id(&self) -> ConnectorMutationOperationId {
        self.operation_id
    }
    pub fn owner(&self) -> &LocalConnectorBindingKey {
        &self.owner
    }
    pub fn operation(&self) -> &ConnectorMetadataMaintenanceOperation {
        &self.operation
    }
    pub const fn request_digest(&self) -> [u8; 32] {
        self.request_digest
    }
    pub fn validate(&self) -> Result<(), ConnectorError> {
        self.operation.validate()?;
        if self.operation.table().owner() != &self.owner.catalog_name
            || request_digest(self.operation_id, &self.owner, &self.operation)
                != self.request_digest
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "metadata maintenance request owner or digest is invalid",
            ));
        }
        Ok(())
    }
}

impl fmt::Debug for ConnectorMetadataMaintenancePlanningRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectorMetadataMaintenancePlanningRequest")
            .field("operation_id", &self.operation_id)
            .field("owner", &self.owner)
            .field("operation_kind", &self.operation.kind())
            .field("request_digest", &self.request_digest)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ConnectorMetadataMaintenancePlanSummary {
    source_items: u64,
    replacement_items: u64,
    candidate_versions: u64,
    cleanup_candidates: u64,
    total_bytes: u64,
}
impl ConnectorMetadataMaintenancePlanSummary {
    pub const fn new(
        source_items: u64,
        replacement_items: u64,
        candidate_versions: u64,
        cleanup_candidates: u64,
        total_bytes: u64,
    ) -> Self {
        Self {
            source_items,
            replacement_items,
            candidate_versions,
            cleanup_candidates,
            total_bytes,
        }
    }
    pub const fn source_items(self) -> u64 {
        self.source_items
    }
    pub const fn replacement_items(self) -> u64 {
        self.replacement_items
    }
    pub const fn candidate_versions(self) -> u64 {
        self.candidate_versions
    }
    pub const fn cleanup_candidates(self) -> u64 {
        self.cleanup_candidates
    }
    pub const fn total_bytes(self) -> u64 {
        self.total_bytes
    }
    fn digest_into(self, hash: &mut Sha256) {
        for value in [
            self.source_items,
            self.replacement_items,
            self.candidate_versions,
            self.cleanup_candidates,
            self.total_bytes,
        ] {
            hash.update(value.to_be_bytes());
        }
    }
}

#[derive(Clone, Eq, PartialEq)]
pub struct ConnectorMetadataMaintenancePlan {
    schema_version: u16,
    owner: LocalConnectorBindingKey,
    operation_id: ConnectorMutationOperationId,
    operation_kind: Arc<str>,
    request_digest: [u8; 32],
    intent_digest: [u8; 32],
    summary: ConnectorMetadataMaintenancePlanSummary,
    connector_payload: Bytes,
    plan_digest: [u8; 32],
}
impl ConnectorMetadataMaintenancePlan {
    pub fn try_new(
        request: &ConnectorMetadataMaintenancePlanningRequest,
        intent_digest: [u8; 32],
        summary: ConnectorMetadataMaintenancePlanSummary,
        connector_payload: Bytes,
    ) -> Result<Self, ConnectorError> {
        request.validate()?;
        validate_payload(&connector_payload, "plan")?;
        let plan_digest = plan_digest(
            request.request_digest,
            intent_digest,
            summary,
            &connector_payload,
        );
        Ok(Self {
            schema_version: CONNECTOR_METADATA_MAINTENANCE_CONTRACT_VERSION,
            owner: request.owner.clone(),
            operation_id: request.operation_id,
            operation_kind: request.operation.kind().into(),
            request_digest: request.request_digest,
            intent_digest,
            summary,
            connector_payload,
            plan_digest,
        })
    }

    /// Rebuilds a plan previously persisted by the coordinator operation owner.
    ///
    /// The caller must already have recovered the exact owner from its durable
    /// record. This constructor validates every bounded carrier field and the
    /// semantic plan digest; it deliberately cannot recreate an operation from
    /// a current connector generation.
    pub fn try_restore(
        owner: LocalConnectorBindingKey,
        operation_id: ConnectorMutationOperationId,
        operation_kind: impl Into<Arc<str>>,
        request_digest: [u8; 32],
        intent_digest: [u8; 32],
        summary: ConnectorMetadataMaintenancePlanSummary,
        connector_payload: Bytes,
        plan_digest: [u8; 32],
    ) -> Result<Self, ConnectorError> {
        let operation_kind = operation_kind.into();
        validate_kind(&operation_kind)?;
        validate_payload(&connector_payload, "plan")?;
        let plan = Self {
            schema_version: CONNECTOR_METADATA_MAINTENANCE_CONTRACT_VERSION,
            owner,
            operation_id,
            operation_kind,
            request_digest,
            intent_digest,
            summary,
            connector_payload,
            plan_digest,
        };
        plan.validate()?;
        Ok(plan)
    }

    pub const fn schema_version(&self) -> u16 {
        self.schema_version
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
    pub const fn intent_digest(&self) -> [u8; 32] {
        self.intent_digest
    }
    pub const fn summary(&self) -> ConnectorMetadataMaintenancePlanSummary {
        self.summary
    }
    pub fn connector_payload(&self) -> &Bytes {
        &self.connector_payload
    }
    pub const fn plan_digest(&self) -> [u8; 32] {
        self.plan_digest
    }
    pub fn validate(&self) -> Result<(), ConnectorError> {
        validate_kind(&self.operation_kind)?;
        validate_payload(&self.connector_payload, "plan")?;
        if self.schema_version != CONNECTOR_METADATA_MAINTENANCE_CONTRACT_VERSION
            || plan_digest(
                self.request_digest,
                self.intent_digest,
                self.summary,
                &self.connector_payload,
            ) != self.plan_digest
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "metadata maintenance plan digest is invalid",
            ));
        }
        Ok(())
    }
}
impl fmt::Debug for ConnectorMetadataMaintenancePlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectorMetadataMaintenancePlan")
            .field("schema_version", &self.schema_version)
            .field("owner", &self.owner)
            .field("operation_id", &self.operation_id)
            .field("operation_kind", &self.operation_kind)
            .field("request_digest", &self.request_digest)
            .field("intent_digest", &self.intent_digest)
            .field("summary", &self.summary)
            .field("connector_payload_len", &self.connector_payload.len())
            .field("plan_digest", &self.plan_digest)
            .finish()
    }
}

#[derive(Clone)]
pub struct ConnectorMetadataMaintenanceExecuteRequest {
    pub plan: ConnectorMetadataMaintenancePlan,
    pub context: ConnectorRequestContext,
}
impl ConnectorMetadataMaintenanceExecuteRequest {
    pub fn try_new(
        plan: ConnectorMetadataMaintenancePlan,
        context: ConnectorRequestContext,
    ) -> Result<Self, ConnectorError> {
        plan.validate()?;
        Ok(Self { plan, context })
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ConnectorManifestRewriteMetrics {
    pub rewritten: u64,
    pub added: u64,
    pub kept: u64,
    pub processed_entries: u64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ConnectorMetadataMaintenanceReceiptSummary {
    pub affected_versions: u64,
    pub removed_statistics_count: Option<u64>,
    pub rewritten_items: u64,
    pub added_items: u64,
    pub cleanup_succeeded: u64,
    pub cleanup_failed: u64,
    pub manifest_rewrite_metrics: Option<ConnectorManifestRewriteMetrics>,
}

#[derive(Clone, Eq, PartialEq)]
pub struct ConnectorMetadataMaintenanceReceipt {
    schema_version: u16,
    descriptor: CatalogConnectorBinding,
    incarnation: LocalConnectorBindingEpoch,
    operation_id: ConnectorMutationOperationId,
    operation_kind: Arc<str>,
    request_digest: [u8; 32],
    plan_digest: [u8; 32],
    intent_digest: [u8; 32],
    summary: ConnectorMetadataMaintenanceReceiptSummary,
    connector_payload: Bytes,
    connector_payload_digest: [u8; 32],
}
impl ConnectorMetadataMaintenanceReceipt {
    pub fn try_new(
        descriptor: CatalogConnectorBinding,
        incarnation: LocalConnectorBindingEpoch,
        operation_id: ConnectorMutationOperationId,
        operation_kind: impl Into<Arc<str>>,
        request_digest: [u8; 32],
        plan_digest: [u8; 32],
        intent_digest: [u8; 32],
        summary: ConnectorMetadataMaintenanceReceiptSummary,
        connector_payload: Bytes,
    ) -> Result<Self, ConnectorError> {
        let operation_kind = operation_kind.into();
        validate_kind(&operation_kind)?;
        validate_payload(&connector_payload, "receipt")?;
        let connector_payload_digest = digest_with_domain(RECEIPT_DOMAIN, &connector_payload);
        Ok(Self {
            schema_version: CONNECTOR_METADATA_MAINTENANCE_CONTRACT_VERSION,
            descriptor,
            incarnation,
            operation_id,
            operation_kind,
            request_digest,
            plan_digest,
            intent_digest,
            summary,
            connector_payload,
            connector_payload_digest,
        })
    }
    pub fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }
    pub const fn schema_version(&self) -> u16 {
        self.schema_version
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
    pub const fn intent_digest(&self) -> [u8; 32] {
        self.intent_digest
    }
    pub const fn summary(&self) -> ConnectorMetadataMaintenanceReceiptSummary {
        self.summary
    }
    pub fn connector_payload(&self) -> &Bytes {
        &self.connector_payload
    }
    pub const fn connector_payload_digest(&self) -> [u8; 32] {
        self.connector_payload_digest
    }
}
impl fmt::Debug for ConnectorMetadataMaintenanceReceipt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectorMetadataMaintenanceReceipt")
            .field("schema_version", &self.schema_version)
            .field("descriptor", &self.descriptor)
            .field("incarnation", &self.incarnation)
            .field("operation_id", &self.operation_id)
            .field("operation_kind", &self.operation_kind)
            .field("plan_digest", &self.plan_digest)
            .field("connector_payload_len", &self.connector_payload.len())
            .finish()
    }
}

/// Read-only observation request for one base table.
///
/// This request deliberately carries no operation id: the observation is not a
/// mutation attempt, so it never joins the durable maintenance lifecycle and
/// never produces a plan, a receipt or a marker.
#[derive(Clone)]
pub struct ConnectorMaxCompactableDataFilesRequest {
    pub table: ConnectorTableHandle,
    pub context: ConnectorRequestContext,
}

impl ConnectorMaxCompactableDataFilesRequest {
    pub fn try_new(
        table: ConnectorTableHandle,
        context: ConnectorRequestContext,
    ) -> Result<Self, ConnectorError> {
        Ok(Self { table, context })
    }
}

impl fmt::Debug for ConnectorMaxCompactableDataFilesRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectorMaxCompactableDataFilesRequest")
            .field("owner", self.table.owner())
            .finish_non_exhaustive()
    }
}

/// Connector-neutral scalar answer. `None` means the connector exposes no such
/// observation for this table; it is not a zero.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ConnectorMaxCompactableDataFiles {
    value: Option<u64>,
}

impl ConnectorMaxCompactableDataFiles {
    pub const fn new(value: Option<u64>) -> Self {
        Self { value }
    }
    pub const fn value(self) -> Option<u64> {
        self.value
    }
}

/// The original read-only scalar Source. A returned scalar is not an exit
/// receipt. A caller retains this Source through both the result and actual
/// close, including after a borrowed waiter is cancelled.
pub trait ConnectorMaxCompactableDataFilesSource: Send + Sync {
    fn poll_result(
        &self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<ConnectorMaxCompactableDataFiles, ConnectorError>>;
    /// Only Ok proves actual I/O and CPU/footer exit. Ordinary refusal belongs
    /// to poll_result; an unproven exit must never be converted to Ok.
    fn poll_closed(
        &self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), ConnectorError>>;
    fn local_failure(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>>;
}

/// Strong original custody, installed by the caller before the first poll.
/// This is an observation, not a mutation, receipt or publication journal.
pub struct ConnectorMaxCompactableDataFilesExecution {
    source: Arc<dyn ConnectorMaxCompactableDataFilesSource>,
}
impl ConnectorMaxCompactableDataFilesExecution {
    pub fn from_source(source: Arc<dyn ConnectorMaxCompactableDataFilesSource>) -> Self {
        Self { source }
    }
    pub fn poll_result(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<ConnectorMaxCompactableDataFiles, ConnectorError>> {
        self.source.poll_result(cx)
    }
    pub fn poll_closed(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), ConnectorError>> {
        self.source.poll_closed(cx)
    }
    pub fn local_failure(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
        self.source.local_failure()
    }
}

pub type ConnectorMetadataMaintenanceOutcome =
    ExternalMutationOutcome<ConnectorMetadataMaintenanceReceipt>;
pub type ConnectorMetadataMaintenanceFuture<'a, T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<T, ConnectorError>> + Send + 'a>>;

/// Object responsibility in the original execution, independent of business
/// success. Disposed requires that exact cleanup actually finished; timeout,
/// a completed business future, or a lost caller never establishes it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorMetadataCleanupResponsibility {
    Retained,
    Disposed,
}

/// Read/poll view of the connector's ORIGINAL active execution row. Creating a
/// view grants no admission, and dropping a waiter never destroys that row.
pub trait ConnectorMetadataMaintenanceExecutionSource: Send + Sync {
    /// Pure observation of the same source; never clone the owned object graph,
    /// poll a completed business F, retry a publication, or authorize deletion.
    fn cleanup_responsibility(&self) -> ConnectorMetadataCleanupResponsibility;
    fn poll_result(
        &self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<ConnectorMetadataMaintenanceOutcome, ConnectorError>>;
    fn retained_result(
        &self,
    ) -> Option<Result<ConnectorMetadataMaintenanceOutcome, ConnectorError>>;
}

/// Move-only view installed in the original application session before wait.
/// The source stays in the connector's active row through actual future exit.
pub struct ConnectorMetadataMaintenanceExecution {
    source: Arc<dyn ConnectorMetadataMaintenanceExecutionSource>,
    validation: Option<(
        ConnectorMetadataMaintenanceSession,
        ConnectorMetadataMaintenancePlan,
    )>,
}
impl ConnectorMetadataMaintenanceExecution {
    pub fn cleanup_responsibility(&self) -> ConnectorMetadataCleanupResponsibility {
        self.source.cleanup_responsibility()
    }
    pub fn from_source(source: Arc<dyn ConnectorMetadataMaintenanceExecutionSource>) -> Self {
        Self {
            source,
            validation: None,
        }
    }
    fn validate_result(
        &self,
        result: Result<ConnectorMetadataMaintenanceOutcome, ConnectorError>,
    ) -> Result<ConnectorMetadataMaintenanceOutcome, ConnectorError> {
        let outcome = result?;
        if let Some((lease, plan)) = &self.validation {
            lease.validate_outcome(plan, &outcome)?;
        }
        Ok(outcome)
    }
    pub fn poll_result(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<ConnectorMetadataMaintenanceOutcome, ConnectorError>> {
        use std::task::Poll;
        match self.source.poll_result(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(result) => Poll::Ready(self.validate_result(result)),
        }
    }
    pub async fn wait(&mut self) -> Result<ConnectorMetadataMaintenanceOutcome, ConnectorError> {
        std::future::poll_fn(|cx| self.poll_result(cx)).await
    }
    /// Observed publication facts survive even an execution-frame Drop panic.
    /// This observer does not prove actual exit or permit another publication request.
    pub fn retained_result(
        &self,
    ) -> Option<Result<ConnectorMetadataMaintenanceOutcome, ConnectorError>> {
        self.source
            .retained_result()
            .map(|result| self.validate_result(result))
    }
}

pub trait ConnectorMetadataMaintenance: Send + Sync {
    fn refresh_snapshot_expiry_policy(
        &self,
    ) -> Result<ConnectorRefreshSnapshotExpiryPolicy, ConnectorError> {
        Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "connector does not support refresh snapshot expiry",
        ))
    }
    /// Same-generation source facts, captured before the first physical poll.
    /// An implementation must quote its actual closed factory/owned headers;
    /// this default does NOT run a legacy synchronous or result-only path.
    fn io_profile(&self) -> Result<ConnectorMetadataMaintenanceIoProfile, ConnectorError> {
        Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "connector has no metadata async action source author",
        ))
    }

    fn descriptor(&self) -> &CatalogConnectorBinding;
    fn binding_key(&self) -> &LocalConnectorBindingKey;
    fn plan_maintenance(
        &self,
        request: ConnectorMetadataMaintenancePlanningRequest,
    ) -> ConnectorMetadataMaintenanceFuture<'_, ConnectorMetadataMaintenancePlan>;
    fn begin_execute(
        &self,
        request: ConnectorMetadataMaintenanceExecuteRequest,
    ) -> Result<ConnectorMetadataMaintenanceExecution, ConnectorError>;
    /// Reads the largest number of data files the connector would place into one
    /// of its own rewrite groups for this table. The grouping rule stays
    /// connector-private; only the resulting scalar crosses this boundary.
    ///
    /// This call is explicitly expensive: answering it requires the connector to
    /// enumerate the table's live manifests. It is reserved for background
    /// maintenance policy and must never be placed on a SQL planning path.
    fn begin_read_max_compactable_data_files(
        &self,
        _request: ConnectorMaxCompactableDataFilesRequest,
        _cpu: Arc<dyn super::ConnectorMetadataCpuPort>,
    ) -> Result<ConnectorMaxCompactableDataFilesExecution, ConnectorError> {
        Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "connector has no original compactable-file observation source",
        ))
    }

    fn read_max_compactable_data_files(
        &self,
        request: ConnectorMaxCompactableDataFilesRequest,
    ) -> ConnectorMetadataMaintenanceFuture<'_, ConnectorMaxCompactableDataFiles> {
        Box::pin(async move {
            let _ = request;
            Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "connector does not observe compactable data file groups",
            ))
        })
    }
}

pub trait ConnectorMetadataMaintenanceResolver: Send + Sync {
    fn acquire_current_metadata_maintenance(
        &self,
        catalog_name: &CatalogName,
    ) -> Result<ConnectorMetadataMaintenanceSession, ConnectorError>;
    fn acquire_exact_metadata_maintenance(
        &self,
        control_runtime_id: ConnectorControlRuntimeId,
    ) -> Result<ConnectorMetadataMaintenanceSession, ConnectorError>;
}

#[derive(Clone)]
pub struct ConnectorMetadataMaintenanceSession {
    descriptor: CatalogConnectorBinding,
    control_runtime_id: ConnectorControlRuntimeId,
    local_connector_binding_key: LocalConnectorBindingKey,
    metadata: Arc<dyn ConnectorMetadata>,
    maintenance: Arc<dyn ConnectorMetadataMaintenance>,
    _release: Arc<MaintenanceRelease>,
}
struct MaintenanceRelease {
    release: Mutex<Option<Box<dyn FnOnce() + Send + Sync>>>,
}
impl ConnectorMetadataMaintenanceSession {
    pub fn new(
        descriptor: CatalogConnectorBinding,
        control_runtime_id: ConnectorControlRuntimeId,
        connector_incarnation: LocalConnectorBindingEpoch,
        metadata: Arc<dyn ConnectorMetadata>,
        maintenance: Arc<dyn ConnectorMetadataMaintenance>,
        release: impl FnOnce() + Send + Sync + 'static,
    ) -> Result<Self, ConnectorError> {
        let local_connector_binding_key = LocalConnectorBindingKey {
            catalog_name: descriptor.catalog_name.clone(),
            incarnation: connector_incarnation,
        };
        if metadata.catalog_name() != &descriptor.catalog_name
            || maintenance.descriptor() != &descriptor
            || maintenance.binding_key() != &local_connector_binding_key
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "metadata maintenance capabilities do not match lease generation",
            ));
        }
        Ok(Self {
            descriptor,
            control_runtime_id,
            local_connector_binding_key,
            metadata,
            maintenance,
            _release: Arc::new(MaintenanceRelease {
                release: Mutex::new(Some(Box::new(release))),
            }),
        })
    }
    pub fn io_profile(&self) -> Result<ConnectorMetadataMaintenanceIoProfile, ConnectorError> {
        self.maintenance.io_profile()
    }
    pub fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }
    pub const fn control_runtime_id(&self) -> ConnectorControlRuntimeId {
        self.control_runtime_id
    }
    pub fn metadata(&self) -> &Arc<dyn ConnectorMetadata> {
        &self.metadata
    }
    pub fn refresh_snapshot_expiry_policy(
        &self,
    ) -> Result<ConnectorRefreshSnapshotExpiryPolicy, ConnectorError> {
        self.maintenance.refresh_snapshot_expiry_policy()
    }
    /// Builds and validates a connector planning request behind the FE-owned
    /// runtime lease. The connector's legacy binding fence stays internal to
    /// this capability boundary.
    pub async fn plan_operation(
        &self,
        operation_id: ConnectorMutationOperationId,
        operation: ConnectorMetadataMaintenanceOperation,
        context: ConnectorRequestContext,
    ) -> Result<ConnectorMetadataMaintenancePlan, ConnectorError> {
        let request = ConnectorMetadataMaintenancePlanningRequest::try_new(
            operation_id,
            self.local_connector_binding_key.clone(),
            operation,
            context,
        )?;
        self.plan_maintenance(request).await
    }
    pub async fn plan_maintenance(
        &self,
        request: ConnectorMetadataMaintenancePlanningRequest,
    ) -> Result<ConnectorMetadataMaintenancePlan, ConnectorError> {
        request.validate()?;
        if request.owner != self.local_connector_binding_key {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "metadata maintenance request does not match lease",
            ));
        }
        let plan = self.maintenance.plan_maintenance(request.clone()).await?;
        plan.validate()?;
        if plan.owner != self.local_connector_binding_key
            || plan.operation_id != request.operation_id
            || plan.operation_kind.as_ref() != request.operation.kind()
            || plan.request_digest != request.request_digest
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "metadata maintenance plan does not match request",
            ));
        }
        Ok(plan)
    }
    /// Install a connector-owned execution before any borrowed wait can poll I/O.
    pub fn begin_execute(
        &self,
        request: ConnectorMetadataMaintenanceExecuteRequest,
    ) -> Result<ConnectorMetadataMaintenanceExecution, ConnectorError> {
        self.validate_plan(&request.plan)?;
        let plan = request.plan.clone();
        let mut execution = self.maintenance.begin_execute(request)?;
        execution.validation = Some((self.clone(), plan));
        Ok(execution)
    }
    /// Read-only passthrough. It shares the maintenance lease because the
    /// observation needs the connector's own runtime and file access, but it
    /// deliberately validates nothing beyond exact handle ownership: there is
    /// no plan, no operation id and no outcome to reconcile.
    pub fn begin_read_max_compactable_data_files(
        &self,
        request: ConnectorMaxCompactableDataFilesRequest,
        cpu: Arc<dyn super::ConnectorMetadataCpuPort>,
    ) -> Result<ConnectorMaxCompactableDataFilesExecution, ConnectorError> {
        if request.table.owner() != &self.local_connector_binding_key.catalog_name {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "metadata maintenance observation table does not match lease",
            ));
        }
        self.maintenance
            .begin_read_max_compactable_data_files(request, cpu)
    }
    pub async fn read_max_compactable_data_files(
        &self,
        request: ConnectorMaxCompactableDataFilesRequest,
    ) -> Result<ConnectorMaxCompactableDataFiles, ConnectorError> {
        if request.table.owner() != &self.local_connector_binding_key.catalog_name {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "metadata maintenance observation table does not match lease",
            ));
        }
        self.maintenance
            .read_max_compactable_data_files(request)
            .await
    }
    fn validate_plan(&self, plan: &ConnectorMetadataMaintenancePlan) -> Result<(), ConnectorError> {
        plan.validate()?;
        if plan.owner != self.local_connector_binding_key {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "metadata maintenance plan does not match lease",
            ));
        }
        Ok(())
    }
    fn validate_outcome(
        &self,
        plan: &ConnectorMetadataMaintenancePlan,
        outcome: &ExternalMutationOutcome<ConnectorMetadataMaintenanceReceipt>,
    ) -> Result<(), ConnectorError> {
        match outcome {
            ExternalMutationOutcome::KnownCommitted { receipt, .. } => {
                if receipt.descriptor != self.descriptor
                    || receipt.schema_version != CONNECTOR_METADATA_MAINTENANCE_CONTRACT_VERSION
                    || receipt.incarnation != self.local_connector_binding_key.incarnation
                    || receipt.operation_id != plan.operation_id
                    || receipt.operation_kind.as_ref() != plan.operation_kind.as_ref()
                    || receipt.request_digest != plan.request_digest
                    || receipt.plan_digest != plan.plan_digest
                    || receipt.intent_digest != plan.intent_digest
                {
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::InvalidRequest,
                        "metadata maintenance receipt does not match plan",
                    ));
                }
            }
            ExternalMutationOutcome::CommitUnknown { evidence, .. } => {
                self.validate_evidence(plan.operation_id, plan.operation_kind(), evidence)?
            }
            ExternalMutationOutcome::KnownUncommitted { .. } => {}
        }
        Ok(())
    }
    fn validate_evidence(
        &self,
        operation_id: ConnectorMutationOperationId,
        kind: &str,
        evidence: &ExternalMutationEvidence,
    ) -> Result<(), ConnectorError> {
        if evidence.descriptor() != &self.descriptor
            || evidence.incarnation() != self.local_connector_binding_key.incarnation
            || evidence.operation_id() != operation_id
            || evidence.operation_kind() != kind
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "metadata maintenance evidence does not match lease",
            ));
        }
        Ok(())
    }
}
impl Drop for MaintenanceRelease {
    fn drop(&mut self) {
        if let Ok(mut release) = self.release.lock()
            && let Some(release) = release.take()
        {
            release();
        }
    }
}

pub(crate) fn validate_metadata_maintenance_owner(
    descriptor: &CatalogConnectorBinding,
    incarnation: LocalConnectorBindingEpoch,
    maintenance: &dyn ConnectorMetadataMaintenance,
) -> Result<(), ConnectorError> {
    if maintenance.descriptor() != descriptor
        || maintenance.binding_key().catalog_name != descriptor.catalog_name
        || maintenance.binding_key().incarnation != incarnation
    {
        return Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "metadata maintenance capability owner does not match control binding",
        ));
    }
    Ok(())
}

fn request_digest(
    operation_id: ConnectorMutationOperationId,
    owner: &LocalConnectorBindingKey,
    operation: &ConnectorMetadataMaintenanceOperation,
) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(REQUEST_DOMAIN);
    hash.update(CONNECTOR_METADATA_MAINTENANCE_CONTRACT_VERSION.to_be_bytes());
    hash.update(operation_id.to_bytes());
    digest_bytes(&mut hash, owner.catalog_name.as_str().as_bytes());
    hash.update(owner.incarnation.to_bytes());
    operation.digest_into(&mut hash);
    hash.finalize().into()
}
fn plan_digest(
    request: [u8; 32],
    state: [u8; 32],
    summary: ConnectorMetadataMaintenancePlanSummary,
    payload: &Bytes,
) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(PLAN_DOMAIN);
    hash.update(CONNECTOR_METADATA_MAINTENANCE_CONTRACT_VERSION.to_be_bytes());
    hash.update(request);
    hash.update(state);
    summary.digest_into(&mut hash);
    digest_bytes(&mut hash, payload);
    hash.finalize().into()
}
fn validate_payload(payload: &Bytes, kind: &str) -> Result<(), ConnectorError> {
    if payload.len() > MAX_CONNECTOR_METADATA_MAINTENANCE_CONNECTOR_PAYLOAD_BYTES {
        return Err(ConnectorError::new(
            ConnectorErrorKind::ResourceExhausted,
            format!("metadata maintenance {kind} payload exceeds hard limit"),
        ));
    }
    Ok(())
}
fn validate_kind(kind: &str) -> Result<(), ConnectorError> {
    if matches!(
        kind,
        REWRITE_METADATA_LAYOUT_KIND
            | EXPIRE_TABLE_VERSIONS_KIND
            | SET_CURRENT_SNAPSHOT_KIND
            | REMOVE_TABLE_STATISTICS_KIND
    ) {
        Ok(())
    } else {
        Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "unknown metadata maintenance operation kind",
        ))
    }
}
fn digest_bytes(hash: &mut Sha256, value: &[u8]) {
    hash.update((value.len() as u64).to_be_bytes());
    hash.update(value);
}
fn digest_with_domain(domain: &[u8], value: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(domain);
    digest_bytes(&mut hash, value);
    hash.finalize().into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connector::{
        ConnectorListTablesRequest, ConnectorName, ConnectorNamespaceRequest,
        ConnectorTableIdentity, ConnectorTableMetadata, ConnectorTableRequest,
        ExternalMutationEffect, ExternalMutationFinalization,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll};

    #[test]
    fn fixed_geometry_requires_no_route_but_runtime_profile_requires_real_facts() {
        let geometry = ConnectorMetadataMaintenanceIoGeometry::new(
            std::num::NonZeroUsize::new(8).unwrap(),
            std::num::NonZeroU64::new(11).unwrap(),
            std::num::NonZeroU64::new(13).unwrap(),
        );
        assert!(ConnectorMetadataMaintenanceIoProfile::from_geometry(geometry, vec![]).is_err());
        let profile = ConnectorMetadataMaintenanceIoProfile::from_geometry(
            geometry,
            vec![novarocks_resource_api::SharedDependency::LocalHost],
        )
        .unwrap();
        assert_eq!(*profile.geometry(), geometry);
        assert_eq!(profile.max_concurrent_io().get(), 8);
        assert_eq!(profile.metadata_bytes().get(), 11);
        assert_eq!(profile.initial_owned_bytes().get(), 13);
        assert_eq!(
            profile.initial_dependencies(),
            &[novarocks_resource_api::SharedDependency::LocalHost]
        );
        assert!(
            ConnectorMetadataMaintenanceIoProfile::from_geometry(
                geometry,
                vec![
                    novarocks_resource_api::SharedDependency::LocalHost,
                    novarocks_resource_api::SharedDependency::LocalHost
                ],
            )
            .is_err()
        );
    }

    // SPI boundary coverage: connector attempt facts remain opaque, but
    // the lease must bind the fixed intent and all plan identities exactly.
    struct Metadata(CatalogName);
    impl ConnectorMetadata for Metadata {
        fn catalog_name(&self) -> &CatalogName {
            &self.0
        }
        fn namespace_exists(&self, _: ConnectorNamespaceRequest) -> Result<bool, ConnectorError> {
            unreachable!()
        }
        fn table_exists(&self, _: ConnectorTableRequest) -> Result<bool, ConnectorError> {
            unreachable!()
        }
        fn list_tables(
            &self,
            _: ConnectorListTablesRequest,
        ) -> Result<Vec<ConnectorTableIdentity>, ConnectorError> {
            unreachable!()
        }
        fn load_table(
            &self,
            _: ConnectorTableRequest,
            _: &mut crate::connector::read_stack::ConnectorReadSchemaCreation<'_>,
        ) -> Result<
            ConnectorTableMetadata,
            novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
        > {
            unreachable!()
        }
    }
    struct Connector {
        descriptor: CatalogConnectorBinding,
        binding: LocalConnectorBindingKey,
        foreign: AtomicUsize,
    }
    impl ConnectorMetadataMaintenance for Connector {
        fn descriptor(&self) -> &CatalogConnectorBinding {
            &self.descriptor
        }
        fn binding_key(&self) -> &LocalConnectorBindingKey {
            &self.binding
        }
        fn plan_maintenance(
            &self,
            request: ConnectorMetadataMaintenancePlanningRequest,
        ) -> ConnectorMetadataMaintenanceFuture<'_, ConnectorMetadataMaintenancePlan> {
            Box::pin(async move {
                ConnectorMetadataMaintenancePlan::try_new(
                    &request,
                    [3; 32],
                    ConnectorMetadataMaintenancePlanSummary::default(),
                    Bytes::from_static(b"fixed intent"),
                )
            })
        }
        fn begin_execute(
            &self,
            request: ConnectorMetadataMaintenanceExecuteRequest,
        ) -> Result<ConnectorMetadataMaintenanceExecution, ConnectorError> {
            let mode = self.foreign.load(Ordering::SeqCst);
            let plan = request.plan;
            let receipt = ConnectorMetadataMaintenanceReceipt::try_new(
                self.descriptor.clone(),
                self.binding.incarnation,
                plan.operation_id(),
                plan.operation_kind(),
                if mode == 1 {
                    [9; 32]
                } else {
                    plan.request_digest()
                },
                if mode == 2 {
                    [9; 32]
                } else {
                    plan.plan_digest()
                },
                if mode == 3 {
                    [9; 32]
                } else {
                    plan.intent_digest()
                },
                ConnectorMetadataMaintenanceReceiptSummary::default(),
                Bytes::from_static(b"attempt=2;base=new;request=new"),
            )?;
            Ok(ConnectorMetadataMaintenanceExecution::from_source(
                Arc::new(ReadyExecution(Ok(
                    ExternalMutationOutcome::KnownCommitted {
                        cleanup: crate::connector::ExternalMutationFinalization::Complete,
                        effect: ExternalMutationEffect::Applied,
                        receipt,
                        finalization: ExternalMutationFinalization::Complete,
                    },
                ))),
            ))
        }
    }
    struct ReadyExecution(Result<ConnectorMetadataMaintenanceOutcome, ConnectorError>);
    impl ConnectorMetadataMaintenanceExecutionSource for ReadyExecution {
        fn cleanup_responsibility(&self) -> ConnectorMetadataCleanupResponsibility {
            match &self.0 {
                Ok(
                    ExternalMutationOutcome::KnownCommitted {
                        cleanup: super::super::ExternalMutationFinalization::Complete,
                        ..
                    }
                    | ExternalMutationOutcome::KnownUncommitted {
                        cleanup: super::super::ExternalMutationFinalization::Complete,
                        ..
                    },
                ) => ConnectorMetadataCleanupResponsibility::Disposed,
                _ => ConnectorMetadataCleanupResponsibility::Retained,
            }
        }
        fn poll_result(
            &self,
            _: &mut Context<'_>,
        ) -> Poll<Result<ConnectorMetadataMaintenanceOutcome, ConnectorError>> {
            Poll::Ready(self.0.clone())
        }
        fn retained_result(
            &self,
        ) -> Option<Result<ConnectorMetadataMaintenanceOutcome, ConnectorError>> {
            Some(self.0.clone())
        }
    }
    fn context() -> ConnectorRequestContext {
        ConnectorRequestContext::try_new(
            std::time::Instant::now() + std::time::Duration::from_secs(30),
            novarocks_resource_api::stop::StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
    }
    #[tokio::test]
    async fn fixed_intent_accepts_new_attempt_receipt_and_rejects_foreign_identity() {
        let selected_catalog_name = CatalogName::parse("metadata-lease-test").unwrap();
        let descriptor = CatalogConnectorBinding {
            connector_name: ConnectorName::parse("iceberg").unwrap(),
            catalog_name: selected_catalog_name.clone(),
        };
        let binding = LocalConnectorBindingKey {
            catalog_name: selected_catalog_name.clone(),
            incarnation: LocalConnectorBindingEpoch::from_bytes([2; 16]),
        };
        let connector = Arc::new(Connector {
            descriptor: descriptor.clone(),
            binding: binding.clone(),
            foreign: AtomicUsize::new(0),
        });
        let lease = ConnectorMetadataMaintenanceSession::new(
            descriptor,
            ConnectorControlRuntimeId::from_bytes([1; 16]),
            binding.incarnation,
            Arc::new(Metadata(selected_catalog_name.clone())),
            connector.clone(),
            || {},
        )
        .unwrap();
        let operation = ConnectorMetadataMaintenanceOperation::optimize_manifests(
            ConnectorTableHandle::try_new(selected_catalog_name, Bytes::from_static(b"table"))
                .unwrap(),
        );
        let plan = lease
            .plan_operation(
                ConnectorMutationOperationId::from_bytes([4; 16]),
                operation,
                context(),
            )
            .await
            .unwrap();
        let original_digest = plan.plan_digest();
        let outcome = lease
            .begin_execute(
                ConnectorMetadataMaintenanceExecuteRequest::try_new(plan.clone(), context())
                    .unwrap(),
            )
            .unwrap()
            .wait()
            .await
            .unwrap();
        let ExternalMutationOutcome::KnownCommitted { receipt, .. } = outcome else {
            panic!("valid reprepare receipt rejected")
        };
        assert_eq!(
            receipt.connector_payload().as_ref(),
            b"attempt=2;base=new;request=new"
        );
        assert_eq!(receipt.intent_digest(), [3; 32]);
        assert_eq!(receipt.plan_digest(), original_digest);
        assert_eq!(plan.plan_digest(), original_digest);
        for mode in 1..=3 {
            connector.foreign.store(mode, Ordering::SeqCst);
            assert!(
                lease
                    .begin_execute(
                        ConnectorMetadataMaintenanceExecuteRequest::try_new(
                            plan.clone(),
                            context()
                        )
                        .unwrap()
                    )
                    .unwrap()
                    .wait()
                    .await
                    .is_err()
            );
        }
    }
}
