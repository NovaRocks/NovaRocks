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

//! Iceberg control-plane implementation of metadata-maintenance SPI.
//!
//! This module deliberately owns catalog objects only on the FE.  Its plan is
//! opaque to generic core and its execute path never opens a BE writer or
//! emits a fragment carrier.

use crate::commit::attempt::observation::PublicationJournal;
use crate::commit::attempt::prepared::CatalogPublisher;
use crate::commit::attempt::{self, RetryPolicy};
use crate::commit::model::{
    AttemptToken, BaseIdentity, CommitOperation, Dependency, FileChanges, FrozenRequest,
    OperationIntent, OperationIntentParts, OperationToken, RequestShape, TableTarget,
};
use crate::commit::operation::{IcebergCommitOperation, OperationLimits};
use crate::commit::snapshot_lifecycle_helpers::reclamation::ReclamationReport;
use crate::commit::snapshot_lifecycle_helpers::retention::RetentionPlan;
use crate::commit::staging::PreparedChange;
use novarocks_connector_api::connector::{ConnectorOperationControl, ConnectorRequestContext};
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use novarocks_connector_api::connector::{
    ConnectorExpiryPurpose, ConnectorMaxCompactableDataFiles,
    ConnectorMaxCompactableDataFilesRequest, ConnectorMetadataMaintenance,
    ConnectorMetadataMaintenanceExecuteRequest, ConnectorMetadataMaintenanceExecution,
    ConnectorMetadataMaintenanceExecutionSource, ConnectorMetadataMaintenanceFuture,
    ConnectorMetadataMaintenanceOperation, ConnectorMetadataMaintenanceOutcome,
    ConnectorMetadataMaintenancePlan, ConnectorMetadataMaintenancePlanSummary,
    ConnectorMetadataMaintenancePlanningRequest, ConnectorMetadataMaintenanceReceipt,
    ConnectorMetadataMaintenanceReceiptSummary, ConnectorMutationFailure,
    ConnectorMutationFailureKind, ConnectorRefreshSnapshotExpiryPolicy, ExternalMutationEffect,
    ExternalMutationEvidence, ExternalMutationFinalization, ExternalMutationOutcome,
};
use novarocks_connector_types::{
    CatalogConnectorBinding, ConnectorError, ConnectorErrorKind, ConnectorMutationOperationId,
    LocalConnectorBindingKey,
};

use super::maintenance_admission::{
    RetentionProcedure, validate_retention_procedure, validate_retention_table,
};
use super::maintenance_error::{CommitFailureDisposition, project_maintenance_commit_failure};
use crate::catalog::admission::{CatalogAdmissionRequest, CatalogOperation, connector_unsupported};
use crate::catalog::{CatalogTableName, SnapshotLoading};
use crate::commit::snapshot_lifecycle_helpers::rewrite_manifests::{
    RewriteManifestsPreparer, execute_metrics,
};
use crate::metadata::IcebergTablePayload;
use crate::metadata_context::IcebergMetadataContext;

#[path = "metadata_maintenance/expiry_metadata.rs"]
pub(super) mod expiry_metadata;

#[path = "metadata_maintenance/observation.rs"]
pub(crate) mod observation;

const PLAN_PAYLOAD_VERSION: u16 = 3;
const PAYLOAD_VERSION: u16 = 2;
const MARKER_VERSION: u16 = 2;
const MARKER_PROPERTY: &str = "novarocks.connector.maintenance.v2";
const STATE_DOMAIN: &[u8] = b"novarocks.iceberg.metadata-maintenance.intent.v2\0";
const IDENTITY_DOMAIN: &[u8] = b"novarocks.iceberg.metadata-maintenance.identity.v2\0";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct IcebergMetadataMaintenancePlanPayloadV1 {
    version: u16,
    namespace: String,
    table: String,
    table_uuid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    mv_role: Option<MvRole>,
    evaluation_time_ms: i64,
    operation_kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rollback_snapshot_id: Option<i64>,
    older_than_ms: Option<i64>,
    retain_last: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_snapshots_to_expire: Option<u32>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    clean_expired_metadata: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
enum MvRole {
    Result,
    AggregateState,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct IcebergMetadataMaintenanceMarkerV1 {
    version: u16,
    identity_digest_hex: String,
    incarnation_hex: String,
    operation_id_hex: String,
    operation_kind: String,
    request_digest_hex: String,
    plan_digest_hex: String,
    intent_digest_hex: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct IcebergMetadataMaintenanceReceiptV1 {
    version: u16,
    snapshot_id: Option<i64>,
    attempt_id_hex: String,
    attempt_ordinal: u32,
    base_snapshot_id: Option<i64>,
    metadata_location_digest_hex: String,
    frozen_request_digest_hex: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct IcebergMetadataMaintenanceEvidenceV1 {
    version: u16,
    namespace: String,
    table: String,
    operation_id_hex: String,
    operation_kind: String,
    request_digest_hex: String,
    plan_digest_hex: String,
    intent_digest_hex: String,
    identity_digest_hex: String,
}

/// FE-only Iceberg adapter.  The registry contains process-local catalog
/// clients and credentials; none cross the SPI payload boundary.
pub(crate) struct IcebergMetadataMaintenanceAdapter {
    engine: Arc<MaintenanceEngine>,
    active: Arc<Mutex<HashMap<ConnectorMutationOperationId, Arc<MaintenanceExecution>>>>,
}

pub(crate) struct MaintenanceEngine {
    key: LocalConnectorBindingKey,
    descriptor: CatalogConnectorBinding,
    runtime: Arc<IcebergMetadataContext>,
}

impl std::ops::Deref for IcebergMetadataMaintenanceAdapter {
    type Target = MaintenanceEngine;
    fn deref(&self) -> &Self::Target {
        &self.engine
    }
}

impl IcebergMetadataMaintenanceAdapter {
    pub(crate) fn new(
        key: LocalConnectorBindingKey,
        runtime: Arc<IcebergMetadataContext>,
    ) -> Result<Self, ConnectorError> {
        let descriptor = CatalogConnectorBinding {
            connector_name: novarocks_connector_types::ConnectorName::parse("iceberg")?,
            catalog_name: key.catalog_name.clone(),
        };
        Ok(Self {
            engine: Arc::new(MaintenanceEngine {
                key,
                descriptor,
                runtime,
            }),
            active: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    #[cfg(test)]
    async fn execute(
        &self,
        request: ConnectorMetadataMaintenanceExecuteRequest,
    ) -> Result<ConnectorMetadataMaintenanceOutcome, ConnectorError> {
        let mut execution = self.begin_execute(request)?;
        execution.wait().await
    }
}

impl MaintenanceEngine {
    fn ensure_owner(&self, owner: &LocalConnectorBindingKey) -> Result<(), ConnectorError> {
        if owner != &self.key {
            return Err(invalid(
                "Iceberg metadata maintenance does not match the exact connector generation",
            ));
        }
        Ok(())
    }

    async fn plan_payload(
        &self,
        request: &ConnectorMetadataMaintenancePlanningRequest,
    ) -> Result<
        (
            IcebergMetadataMaintenancePlanPayloadV1,
            [u8; 32],
            ConnectorMetadataMaintenancePlanSummary,
        ),
        ConnectorError,
    > {
        let target = decode_base_table(request.operation().table())?;
        let namespace = target.namespace;
        let table_name = target.table;
        let mv_role = request.operation().mv_target().map(|mv| {
            use novarocks_connector_api::connector::ConnectorMvStorageRole;
            match mv.role {
                ConnectorMvStorageRole::Result => MvRole::Result,
                ConnectorMvStorageRole::AggregateState => MvRole::AggregateState,
            }
        });
        let sql = match request.operation() {
            ConnectorMetadataMaintenanceOperation::RewriteMetadataLayout { .. }
            | ConnectorMetadataMaintenanceOperation::SetCurrentSnapshot { .. }
            | ConnectorMetadataMaintenanceOperation::RemoveTableStatistics { .. } => None,
            ConnectorMetadataMaintenanceOperation::ExpireTableVersions {
                purpose:
                    ConnectorExpiryPurpose::Refresh {
                        target: expected,
                        older_than_ms,
                        max_snapshots_to_expire,
                    },
                ..
            } => {
                // The published handle supplies identity only. The first execution
                // observation owns the current graph, policy and retention count.
                let table_uuid = target
                    .table_info
                    .and_then(|info| info.table_uuid)
                    .ok_or_else(|| {
                        invalid("Iceberg refresh storage handle is missing its physical UUID")
                    })?;
                if table_uuid.as_bytes() != expected.object.as_bytes().as_ref() {
                    return Err(invalid(
                        "Iceberg refresh expiry requires its original storage object",
                    ));
                }
                let payload = IcebergMetadataMaintenancePlanPayloadV1 {
                    version: PLAN_PAYLOAD_VERSION,
                    namespace,
                    table: table_name,
                    table_uuid,
                    mv_role,
                    evaluation_time_ms: now_ms()?,
                    operation_kind: request.operation().kind().to_string(),
                    rollback_snapshot_id: None,
                    older_than_ms: Some(*older_than_ms),
                    retain_last: None,
                    max_snapshots_to_expire: Some(*max_snapshots_to_expire),
                    clean_expired_metadata: false,
                };
                let digest = intent_digest(&payload)?;
                return Ok((
                    payload,
                    digest,
                    ConnectorMetadataMaintenancePlanSummary::new(0, 0, 0, 0, 0),
                ));
            }
            ConnectorMetadataMaintenanceOperation::ExpireTableVersions {
                purpose:
                    ConnectorExpiryPurpose::Sql {
                        older_than_ms,
                        retain_last,
                        execute,
                        ..
                    },
                ..
            } => Some((*older_than_ms, *retain_last, execute)),
        };
        self.runtime
            .control_state()
            .invalidate_table_cache(&namespace, &table_name);
        let loaded = self
            .runtime
            .observe_table_classified_for_request_with_snapshots_async(
                &namespace,
                &table_name,
                &request.context,
                maintenance_snapshot_loading(request.operation().kind()),
            )
            .await
            .map_err(|(kind, message)| ConnectorError::new(kind, message))?;
        let table = loaded.into_table();
        let metadata = table.metadata();
        let (older_than_ms, retain_last, clean_expired_metadata) =
            if let Some((cutoff, retain_last, inputs)) = sql {
                let config = self.runtime.control_state().configuration();
                validate_retention_procedure(
                    RetentionProcedure::ExpireSnapshots,
                    metadata.format_version() as u8,
                    metadata
                        .properties()
                        .get("write.location-provider.impl")
                        .map(String::as_str),
                    metadata.location(),
                    &format!("{namespace}.{table_name}"),
                    inputs.retention,
                    config.maintenance,
                    config.session.is_private(
                        crate::catalog_config::EXPIRE_SNAPSHOTS_MIN_RETENTION_SESSION_PROPERTY,
                    ),
                )?;
                let retain_last = match retain_last {
                    None => {
                        let default =
                            crate::iceberg::spec::TableProperties::new(metadata.properties())
                                .min_snapshots_to_keep()
                                .map_err(iceberg_error)?;
                        let default = i32::try_from(default)
                            .ok()
                            .filter(|count| *count > 0)
                            .ok_or_else(|| {
                                invalid(
                                    "Snapshot retention count must be positive and fit an integer",
                                )
                            })?;
                        Some(default as u32)
                    }
                    Some(value) => Some(value),
                };
                (Some(cutoff), retain_last, inputs.clean_expired_metadata)
            } else {
                (None, None, false)
            };
        let table_uuid = metadata.uuid().to_string();
        if matches!(
            request.operation(),
            ConnectorMetadataMaintenanceOperation::SetCurrentSnapshot { .. }
                | ConnectorMetadataMaintenanceOperation::RemoveTableStatistics { .. }
        ) && target
            .table_info
            .as_ref()
            .and_then(|info| info.table_uuid.as_deref())
            != Some(&table_uuid)
        {
            return Err(invalid(
                "Iceberg recovery requires the originally resolved table UUID",
            ));
        }
        if let Some(target) = request.operation().mv_target()
            && table_uuid.as_bytes() != target.object.as_bytes().as_ref()
        {
            return Err(invalid(
                "Iceberg MV maintenance requires its original storage object",
            ));
        }
        let payload = IcebergMetadataMaintenancePlanPayloadV1 {
            version: PLAN_PAYLOAD_VERSION,
            namespace,
            table: table_name,
            table_uuid,
            mv_role,
            evaluation_time_ms: now_ms()?,
            operation_kind: request.operation().kind().to_string(),
            older_than_ms,
            rollback_snapshot_id: match request.operation() {
                ConnectorMetadataMaintenanceOperation::SetCurrentSnapshot {
                    snapshot_id, ..
                } => Some(*snapshot_id),
                _ => None,
            },
            retain_last,
            max_snapshots_to_expire: None,
            clean_expired_metadata,
        };
        // Only immutable operation intent belongs to the plan digest. Current
        // schema, spec, metadata location and ref head belong to each attempt.
        let intent_digest = intent_digest(&payload)?;
        let summary = ConnectorMetadataMaintenancePlanSummary::new(0, 0, 0, 0, 0);
        Ok((payload, intent_digest, summary))
    }

    fn payload_for_plan(
        &self,
        plan: &ConnectorMetadataMaintenancePlan,
    ) -> Result<IcebergMetadataMaintenancePlanPayloadV1, ConnectorError> {
        let payload: IcebergMetadataMaintenancePlanPayloadV1 = decode_canonical_json(
            plan.connector_payload(),
            "Iceberg metadata maintenance plan",
        )?;
        validate_payload_for_plan(plan, &payload)?;
        Ok(payload)
    }

    fn marker(
        &self,
        plan: &ConnectorMetadataMaintenancePlan,
        _payload: &IcebergMetadataMaintenancePlanPayloadV1,
    ) -> IcebergMetadataMaintenanceMarkerV1 {
        IcebergMetadataMaintenanceMarkerV1 {
            version: MARKER_VERSION,
            identity_digest_hex: hex_encode(identity_digest(&self.descriptor, &self.key, plan)),
            incarnation_hex: hex_encode(self.key.incarnation.to_bytes()),
            operation_id_hex: hex_encode(plan.operation_id().to_bytes()),
            operation_kind: plan.operation_kind().to_string(),
            request_digest_hex: hex_encode(plan.request_digest()),
            plan_digest_hex: hex_encode(plan.plan_digest()),
            intent_digest_hex: hex_encode(plan.intent_digest()),
        }
    }

    fn evidence(
        &self,
        plan: &ConnectorMetadataMaintenancePlan,
        payload: &IcebergMetadataMaintenancePlanPayloadV1,
    ) -> Result<ExternalMutationEvidence, ConnectorError> {
        let evidence = IcebergMetadataMaintenanceEvidenceV1 {
            version: PAYLOAD_VERSION,
            namespace: payload.namespace.clone(),
            table: payload.table.clone(),
            operation_id_hex: hex_encode(plan.operation_id().to_bytes()),
            operation_kind: plan.operation_kind().to_string(),
            request_digest_hex: hex_encode(plan.request_digest()),
            plan_digest_hex: hex_encode(plan.plan_digest()),
            intent_digest_hex: hex_encode(plan.intent_digest()),
            identity_digest_hex: hex_encode(identity_digest(&self.descriptor, &self.key, plan)),
        };
        ExternalMutationEvidence::try_new(
            PAYLOAD_VERSION,
            self.descriptor.clone(),
            self.key.incarnation,
            plan.operation_id(),
            plan.operation_kind(),
            canonical_json(&evidence, "Iceberg metadata maintenance evidence")?,
        )
    }

    async fn reconcile_unknown(
        &self,
        plan: &ConnectorMetadataMaintenancePlan,
        original: ExternalMutationOutcome<ConnectorMetadataMaintenanceReceipt>,
        context: &ConnectorRequestContext,
    ) -> Result<ExternalMutationOutcome<ConnectorMetadataMaintenanceReceipt>, ConnectorError> {
        let ExternalMutationOutcome::CommitUnknown { evidence, .. } = &original else {
            return Ok(original);
        };
        let Some((journal, entry)) =
            PublicationJournal::<MaintenancePublication>::from_evidence(evidence)?
        else {
            return Ok(original);
        };
        if context.check_active().is_err() {
            return Ok(original);
        }
        if evidence.operation_id() != plan.operation_id()
            || evidence.incarnation() != self.key.incarnation
            || evidence.descriptor() != &self.descriptor
            || evidence.operation_kind() != plan.operation_kind()
        {
            return Err(invalid(
                "Maintenance reconciliation evidence differs from the exact operation owner",
            ));
        }
        if matches!(
            journal.catalog_entry_outcome(entry),
            ExternalMutationOutcome::KnownCommitted { .. }
        ) {
            return Ok(public_outcome(journal.catalog_entry_outcome(entry)));
        }
        let payload = self.payload_for_plan(plan)?;
        let descriptor = journal
            .entry_descriptor(entry)
            .ok_or_else(|| invalid("Maintenance reconciliation lost the exact descriptor"))?;
        let target = CatalogTableName::new(payload.namespace.clone(), payload.table.clone());
        let binding = self
            .runtime
            .resources()
            .planning_binding()
            .for_request(context.clone());
        let catalog = Arc::clone(self.runtime.novarocks_catalog());
        let Ok(observed) = catalog
            .load_complete_metadata_for_read(target.clone(), binding.clone())
            .await
        else {
            return Ok(original);
        };
        if observed.metadata.uuid().to_string() != payload.table_uuid {
            return Ok(original);
        }
        let Some(observation) = descriptor
            .attribution
            .observe_at_pointer(&observed.metadata, Some(&observed.metadata_location))
        else {
            return Ok(original);
        };
        if !descriptor.attribution.matches_observation(&observation) {
            return Ok(original);
        }
        journal
            .append_positive_proof_with_finalization(
                descriptor.key,
                observation,
                self.runtime
                    .novarocks_catalog()
                    .positive_attribution_finalization(),
            )
            .map_err(iceberg_error)?;
        if let ExternalMutationOutcome::KnownCommitted {
            receipt,
            effect: ExternalMutationEffect::Applied,
            ..
        } = journal.catalog_entry_outcome(entry)
        {
            if let crate::commit::publication_descriptor::AttributionPlan::Glue(facts) =
                &descriptor.attribution
            {
                crate::catalog::glue::update::retire(&facts.expired, &binding).await;
            }
            if let Some((operation, roots)) = receipt.artifact_cleanup {
                // IRU-5 owned-output cleanup is separate from snapshot GC. It
                // retains the original operation and exact frozen roots.
                let report = operation.cleanup_after_commit_in(&roots, context).await;
                journal.record_entry_cleanup_report(entry, report);
            }
            if let Some(retired) = receipt.retired {
                let mut proof = match journal.commit_outcome(entry) {
                    crate::catalog::error::CatalogOutcome::KnownCommitted { receipt, .. } => {
                        receipt
                    }
                    _ => unreachable!("positive proof is recorded"),
                };
                // This is a fresh diagnostic chain starting point, never a
                // substitute verdict or a planning-base predecessor claim.
                if observed.glue.is_none() {
                    proof.metadata_location = Some(Arc::from(observed.metadata_location));
                }
                let marker = String::from_utf8(
                    canonical_json(&self.marker(plan, &payload), "maintenance marker")?.to_vec(),
                )
                .map_err(|e| internal(e.to_string()))?;
                let owner = Arc::clone(&self.runtime);
                let gc_context = context.clone();
                let result = crate::commit::snapshot_lifecycle_helpers::reclamation::reclaim(
                    owner.as_ref(),
                    target,
                    &retired,
                    &marker,
                    &proof,
                    &gc_context,
                )
                .await;
                record_reclamation_result(
                    &journal,
                    entry,
                    &receipt.reclamation,
                    receipt.refresh,
                    Ok(result),
                );
            }
        }
        self.runtime
            .control_state()
            .invalidate_table_cache(&payload.namespace, &payload.table);
        Ok(public_outcome(journal.catalog_entry_outcome(entry)))
    }

    // Design: ADR-0243 (docs/adr/ADR-0243-statement-authorized-iceberg-metadata-maintenance.md)
    async fn execute_once(
        &self,
        plan: &ConnectorMetadataMaintenancePlan,
        payload: &IcebergMetadataMaintenancePlanPayloadV1,
        context: &ConnectorRequestContext,
        execution: &Weak<MaintenanceExecution>,
    ) -> Result<ExternalMutationOutcome<ConnectorMetadataMaintenanceReceipt>, ConnectorError> {
        context.check_active()?;
        let token = OperationToken::from_mutation(plan.operation_id());
        let runtime = self.runtime.resources().catalog_runtime();
        let observe = |snapshot_loading| {
            runtime.observe_preparation_async(
                async move {
                    self.runtime
                        .observe_table_classified_for_request_with_snapshots_async(
                            &payload.namespace,
                            &payload.table,
                            context,
                            snapshot_loading,
                        )
                        .await
                        .map_err(|(kind, message)| ConnectorError::new(kind, message))
                },
                connector_failure,
            )
        };
        let refresh = payload
            .max_snapshots_to_expire
            .map(|_| RefreshAttempt::new(plan, 0));
        let initial = observe(maintenance_snapshot_loading(plan.operation_kind()))
            .await
            .inspect_err(|_| {
                if let Some(attempt) = refresh {
                    attempt.prepared("load_failed", None);
                }
            })?;
        if initial.table.metadata().uuid().to_string() != payload.table_uuid {
            if let Some(attempt) = refresh {
                attempt.prepared("object_mismatch", None);
            }
            return Ok(rejected(invalid(
                "Iceberg maintenance table UUID was replaced",
            )));
        }
        let is_rewrite = plan.operation_kind()
            == novarocks_connector_api::connector::REWRITE_METADATA_LAYOUT_KIND;
        let mv_root = crate::document_storage::keyed::keys::root_key(
            novarocks_connector_api::connector::MV_RESULT_DOCUMENT_OWNER,
        );
        let initial = if is_rewrite && initial.table.metadata().properties().contains_key(&mv_root)
        {
            let complete = observe(SnapshotLoading::All).await?;
            use crate::document_storage::observation::committed_version;
            if committed_version(&complete.table)? != committed_version(&initial.table)? {
                return Ok(ExternalMutationOutcome::KnownUncommitted {
                    failure: crate::commit::commit_failure::validation_failure(
                        CommitOperation::OptimizeManifests,
                        "Iceberg MV metadata changed while authenticating the original maintenance base",
                    ),
                    cleanup: ExternalMutationFinalization::Complete,
                });
            }
            complete
        } else {
            initial
        };
        let managed_mv = is_rewrite
            && crate::document_storage::keyed::view::mv_binding_root(initial.table.metadata())
                .map_err(crate::document_storage::observation::keyed_read_error)?
                .is_some();
        let keep = match (refresh, payload.max_snapshots_to_expire) {
            (Some(attempt), Some(batch)) => {
                let metadata = initial.table.metadata();
                let cutoff = payload.older_than_ms.expect("validated refresh cutoff");
                if !attempt.enabled(metadata) {
                    None
                } else if !metadata
                    .snapshots()
                    .any(|snapshot| snapshot.timestamp_ms() < cutoff)
                {
                    attempt.prepared("no_candidates", None);
                    None
                } else {
                    // Convert the batch only once, before any concurrent commit.
                    let count = metadata
                        .snapshots()
                        .len()
                        .saturating_sub(batch as usize)
                        .max(1);
                    Some(u32::try_from(count).map_err(|_| {
                        invalid("Snapshot retention count does not fit an unsigned integer")
                    })?)
                }
            }
            _ => payload.retain_last,
        };
        // The two refresh short circuits never reach a retryable publication.
        let original = context;
        let (policy, context) = if refresh.is_some() && keep.is_none() {
            (None, original.clone())
        } else {
            let policy = RetryPolicy::from_properties(initial.table.metadata().properties())
                .map_err(iceberg_error)
                .inspect_err(|_| {
                    if let Some(attempt) = refresh {
                        attempt.prepared("preparation_failed", None);
                    }
                })?;
            let deadline = Instant::now()
                .checked_add(policy.total_timeout())
                .ok_or_else(|| invalid("Maintenance retry deadline overflows monotonic time"))?;
            (
                Some(policy),
                original.clone().with_earlier_deadline(deadline),
            )
        };
        let context = &context;
        let marker = String::from_utf8(
            canonical_json(&self.marker(plan, payload), "maintenance marker")?.to_vec(),
        )
        .map_err(|error| internal(error.to_string()))?;
        let operation = IcebergCommitOperation::new(
            token,
            initial.table.metadata().location(),
            self.runtime.resources().planning_binding().clone(),
            context.clone(),
            runtime.clone(),
            OperationLimits::default(),
        )
        .map_err(iceberg_error)?;
        let journal = PublicationJournal::for_runtime(token, runtime);
        if let Some(execution) = execution.upgrade() {
            execution.retain_operation(operation.clone(), journal.clone());
        }
        if !is_rewrite {
            return self
                .execute_metadata_update(
                    plan,
                    payload,
                    context,
                    original,
                    &operation,
                    &journal,
                    UpdateStart {
                        policy,
                        initial,
                        keep,
                    },
                    marker,
                )
                .await;
        }
        let policy = policy.expect("manifest rewrite always prepares a retry policy");
        let ident = initial.table.identifier().clone();
        let intent = OperationIntent::new(OperationIntentParts {
            target: TableTarget {
                ident: ident.clone(),
                uuid: Some(initial.table.metadata().uuid()),
            },
            target_ref: "main".into(),
            start: if managed_mv {
                initial.table.metadata().current_snapshot().map(|snapshot| {
                    crate::commit::model::StartSnapshot {
                        snapshot_id: snapshot.snapshot_id(),
                        sequence_number: snapshot.sequence_number(),
                    }
                })
            } else {
                None
            },
            changes: FileChanges::default(),
            dependencies: vec![if managed_mv {
                Dependency::RefUnchanged
            } else {
                Dependency::NoRead
            }],
            protocol: crate::commit::model::CommitProtocol::Legacy,
            shape: RequestShape::SnapshotProducing,
            summary: BTreeMap::from([(MARKER_PROPERTY.into(), marker)]),
            token,
        })
        .map_err(iceberg_error)?
        .with_snapshot_loading(if managed_mv {
            SnapshotLoading::All
        } else {
            SnapshotLoading::Refs
        });
        let evidence = self.evidence(plan, payload)?;
        let seed = ReceiptSeed {
            descriptor: self.descriptor.clone(),
            incarnation: self.key.incarnation,
            plan: plan.clone(),
        };
        let preflight_journal = journal.clone();
        let publisher = journal.observe_prepared(Arc::new(CatalogPublisher {
            expected_table_uuid: None,
            catalog_operation: CatalogOperation::RewriteManifests,
            catalog: Arc::clone(self.runtime.novarocks_catalog()),
            ident,
            target_ref: "main".into(),
            operation: token,
            recovery_preflight: Arc::new(move |request, operation| {
                let receipt = seed
                    .for_request(request, rewrite_summary(request)?)
                    .map_err(as_iceberg_error)?;
                preflight_journal.record(
                    evidence.clone(),
                    MaintenancePublication {
                        receipt,
                        retired: None,
                        refresh: None,
                        artifact_cleanup: Some((
                            operation.clone(),
                            request.artifacts().references().iter().cloned().collect(),
                        )),
                        reclamation: Arc::new(Mutex::new(None)),
                    },
                    request,
                )
            }),
        }));
        let preparer = RewriteManifestsPreparer::for_request(
            context.clone(),
            payload.mv_role == Some(MvRole::Result),
        );
        let report = attempt::run(
            &operation,
            &intent,
            &PreparedChange::default(),
            &[&preparer],
            &publisher,
            policy,
        )
        .await;
        let outcome = public_outcome(journal.project(report));
        let outcome = project_commit_failure(outcome, CommitOperation::OptimizeManifests);
        self.runtime
            .control_state()
            .invalidate_table_cache(&payload.namespace, &payload.table);
        Ok(outcome)
    }

    async fn prepare_retention(
        &self,
        payload: &IcebergMetadataMaintenancePlanPayloadV1,
        context: &ConnectorRequestContext,
        table: &crate::iceberg::table::Table,
        refresh: Option<RefreshAttempt>,
        cutoff: i64,
        keep: u32,
        marker: &str,
        retained_decisions: &mut u64,
    ) -> Result<(RetentionPlan, PreparedChange), ConnectorError> {
        let metadata = table.metadata();
        let mut decision = RetentionPlan::owned_decision_bytes(metadata).map_err(iceberg_error)?;
        if payload.clean_expired_metadata {
            decision = decision
                .checked_add(expiry_metadata::dictionary_backing_bytes(table)?)
                .ok_or_else(|| invalid("Retention dictionary backing overflow"))?;
        }
        *retained_decisions = retained_decisions
            .checked_add(decision)
            .ok_or_else(|| invalid("retention journal backing overflow"))?;
        use novarocks_connector_api::connector::{
            MAX_CONNECTOR_METADATA_MAINTENANCE_CONNECTOR_PAYLOAD_BYTES,
            MAX_CONNECTOR_METADATA_MAINTENANCE_MARKER_BYTES,
        };
        let initial_bytes = 2
            * (MAX_CONNECTOR_METADATA_MAINTENANCE_CONNECTOR_PAYLOAD_BYTES
                + MAX_CONNECTOR_METADATA_MAINTENANCE_MARKER_BYTES) as u64;
        let required = retained_decisions
            .checked_add(initial_bytes)
            .and_then(std::num::NonZeroU64::new)
            .ok_or_else(|| invalid("retention journal backing overflow"))?;
        // Reserve for the current decision and all journaled attempts.
        context.reserve_owned_metadata(required).await?;
        let protected = if refresh.is_none() && payload.mv_role == Some(MvRole::Result) {
            crate::commit::slot_change::result_publication_path(metadata, || {
                context.check_active().map_err(as_iceberg_error)
            })
            .map_err(iceberg_error)?
            .protected()
        } else {
            Default::default()
        };
        let retention = RetentionPlan::compute_execute(
            metadata,
            payload.evaluation_time_ms,
            cutoff,
            keep,
            protected,
        )
        .map_err(iceberg_error)
        .inspect_err(|_| {
            if let Some(attempt) = refresh {
                attempt.prepared("retention_failed", None);
            }
        })?;
        let mut updates = retention.updates();
        if let Some(attempt) = refresh {
            attempt.prepared(
                if updates.is_empty() {
                    "no_updates"
                } else {
                    "updates"
                },
                Some(retention.removed_snapshots.len()),
            );
        }
        if payload.clean_expired_metadata {
            updates.extend(
                expiry_metadata::unused_dictionary_updates(
                    table,
                    &retention,
                    context,
                    &self.descriptor,
                    self.key.incarnation,
                    required,
                )
                .await?,
            );
        }
        if !updates.is_empty() {
            updates.push(crate::iceberg::TableUpdate::SetProperties {
                updates: HashMap::from([(MARKER_PROPERTY.into(), marker.to_owned())]),
            });
        }
        let change = PreparedChange {
            requirements: retention.requirements.clone(),
            updates,
        };
        Ok((retention, change))
    }

    // Design: ADR-0243 (docs/adr/ADR-0243-statement-authorized-iceberg-metadata-maintenance.md)
    async fn execute_metadata_update(
        &self,
        plan: &ConnectorMetadataMaintenancePlan,
        payload: &IcebergMetadataMaintenancePlanPayloadV1,
        context: &ConnectorRequestContext,
        original: &ConnectorRequestContext,
        operation: &IcebergCommitOperation,
        journal: &PublicationJournal<MaintenancePublication>,
        start: UpdateStart,
        marker: String,
    ) -> Result<ExternalMutationOutcome<ConnectorMetadataMaintenanceReceipt>, ConnectorError> {
        let started = Instant::now();
        let runtime = self.runtime.resources().catalog_runtime();
        let UpdateStart {
            initial,
            keep,
            policy,
        } = start;
        let ident = initial.table.identifier().clone();
        let mut first = payload.max_snapshots_to_expire.and(Some(initial));
        let edit = MetadataEdit::from_payload(payload)?;
        let (catalog_operation, commit_operation) = edit.operations();
        // Only a SQL procedure publishes a Trino error. A refresh records
        // the original connector failure, including a confirmed conflict.
        let finish = |outcome| {
            if payload.max_snapshots_to_expire.is_some() {
                outcome
            } else {
                project_commit_failure(outcome, commit_operation)
            }
        };
        let mut conflict = None;
        let mut ordinal = 0;
        let mut retained_decisions = 0u64;
        loop {
            if policy.is_some_and(|policy| started.elapsed() >= policy.total_timeout()) {
                return Ok(rejected(deadline("Maintenance retry budget expired")));
            }
            let refresh = payload
                .max_snapshots_to_expire
                .map(|_| RefreshAttempt::new(plan, ordinal));
            let prepare = async {
                context.check_active()?;
                let loaded = if let Some(initial) = first.take() {
                    initial
                } else {
                    let observed = self
                        .runtime
                        .observe_table_classified_for_request_with_snapshots_async(
                            &payload.namespace,
                            &payload.table,
                            context,
                            SnapshotLoading::All,
                        )
                        .await
                        .map_err(|(kind, message)| ConnectorError::new(kind, message))
                        .inspect_err(|_| {
                            if let Some(attempt) = refresh {
                                attempt.prepared("load_failed", None);
                            }
                        })?;
                    if observed.table.metadata().uuid().to_string() != payload.table_uuid {
                        if let Some(attempt) = refresh {
                            attempt.prepared("object_mismatch", None);
                        }
                        return Err(invalid("Iceberg maintenance table UUID was replaced"));
                    }
                    observed
                };
                let metadata = loaded.table.metadata();
                if matches!(edit, MetadataEdit::Rollback(_) | MetadataEdit::DropStats) {
                    recovery::require_ordinary_table(&payload.table, metadata)?;
                }
                let (retention, change, shape, removed_statistics_count) = match edit {
                    MetadataEdit::Rollback(id) => (
                        None,
                        recovery::rollback(metadata, id)?,
                        RequestShape::RefRetention,
                        None,
                    ),
                    MetadataEdit::DropStats => {
                        let change = recovery::drop_statistics(metadata, context)?;
                        let listed = change.updates.len() as u64;
                        (None, change, RequestShape::MetadataOnly, Some(listed))
                    }
                    MetadataEdit::Expire(cutoff) => {
                        if let Some(keep) = keep {
                            if let Some(attempt) = refresh
                                && conflict.is_some()
                                && !attempt.enabled(metadata)
                            {
                                // A disabled retry preserves the previous conflict.
                                return Ok(None);
                            }
                            validate_retention_table(
                                "expire_snapshots",
                                metadata.format_version() as u8,
                                metadata
                                    .properties()
                                    .get("write.location-provider.impl")
                                    .map(String::as_str),
                                metadata.location(),
                                &format!("{}.{}", payload.namespace, payload.table),
                            )
                            .inspect_err(|_| {
                                if let Some(attempt) = refresh {
                                    attempt.prepared("unsupported_table", None);
                                }
                            })?;
                            let (retention, change) = self
                                .prepare_retention(
                                    payload,
                                    context,
                                    &loaded.table,
                                    refresh,
                                    cutoff,
                                    keep,
                                    &marker,
                                    &mut retained_decisions,
                                )
                                .await?;
                            (Some(retention), change, RequestShape::RefRetention, None)
                        } else {
                            // Freeze even the short circuit on the real table base.
                            (
                                None,
                                PreparedChange::default(),
                                RequestShape::RefRetention,
                                None,
                            )
                        }
                    }
                };
                let location = loaded.table.metadata_location().ok_or_else(|| {
                    invalid("Maintenance requires an authoritative metadata location")
                })?;
                let request = crate::commit::staging::freeze_observed_change(
                    ident.clone(),
                    "main",
                    metadata,
                    location,
                    shape,
                    AttemptToken::new(operation.token(), ordinal),
                    change,
                    context,
                    loaded.glue.clone(),
                )
                .map_err(iceberg_error)?;
                Ok(Some((retention, request, removed_statistics_count)))
            };
            let prepared = runtime
                .observe_preparation_async(prepare, connector_failure)
                .await;
            let (retention, request, removed_statistics_count) = match prepared {
                Ok(Some(prepared)) => prepared,
                Ok(None) => {
                    return Ok(conflict.expect("disabled after conflict"));
                }
                Err(error) => return Ok(rejected(error)),
            };
            if policy.is_some_and(|policy| started.elapsed() >= policy.total_timeout()) {
                return Ok(rejected(deadline(
                    "Maintenance retry budget expired after preparation",
                )));
            }
            let retired = retention
                .filter(|decision| !decision.removed_snapshots.is_empty())
                .map(Arc::new);
            let receipt = ReceiptSeed {
                descriptor: self.descriptor.clone(),
                incarnation: self.key.incarnation,
                plan: plan.clone(),
            }
            .for_request(
                &request,
                ConnectorMetadataMaintenanceReceiptSummary {
                    removed_statistics_count,
                    affected_versions: retired
                        .as_ref()
                        .map_or(0, |plan| plan.removed_snapshots.len() as u64),
                    ..Default::default()
                },
            )?;
            journal
                .record(
                    self.evidence(plan, payload)?,
                    MaintenancePublication {
                        receipt,
                        retired: retired.clone(),
                        refresh,
                        artifact_cleanup: None,
                        reclamation: Arc::new(Mutex::new(None)),
                    },
                    &request,
                )
                .map_err(iceberg_error)?;
            let catalog = Arc::clone(self.runtime.novarocks_catalog());
            let send_journal = journal.clone();
            let preparation = context.clone();
            let evidence_policy = catalog.evidence_policy();
            let published = async move {
                send_journal
                    .publish_once(
                        preparation,
                        evidence_policy,
                        move |descriptor, generation, preparation| async move {
                            catalog
                                .prepare_frozen_publication(
                                    request,
                                    catalog_operation,
                                    None,
                                    descriptor,
                                    generation,
                                    preparation,
                                )
                                .await
                        },
                    )
                    .await
            }
            .await;
            let outcome = match published {
                Ok(entry) => public_outcome(journal.catalog_entry_outcome(entry)),
                Err(error) => public_outcome(journal.catalog_bridge_failure(error.to_string())),
            };
            if let ExternalMutationOutcome::KnownUncommitted { ref failure, .. } = outcome
                && failure.kind() == ConnectorMutationFailureKind::Conflict
                && let Some(policy) = policy
                && ordinal < policy.retries()
            {
                let wait = policy.backoff(ordinal);
                if wait >= policy.total_timeout().saturating_sub(started.elapsed()) {
                    return Ok(finish(outcome));
                }
                if let Err(error) = operation.pause(wait).await.map_err(iceberg_error) {
                    return Ok(rejected(error));
                }
                conflict = Some(outcome);
                ordinal += 1;
                continue;
            }
            self.runtime
                .control_state()
                .invalidate_table_cache(&payload.namespace, &payload.table);
            // The retry budget only covers publication. Reclaim under the
            // original statement after the exact Applied entry is confirmed.
            if let Some(retention) = retired
                && matches!(
                    outcome,
                    ExternalMutationOutcome::KnownCommitted {
                        effect: ExternalMutationEffect::Applied,
                        ..
                    }
                )
            {
                let entry = journal
                    .current_entry()
                    .expect("Applied expiration has an entry");
                let proof = match journal.commit_outcome(entry) {
                    crate::catalog::error::CatalogOutcome::KnownCommitted { receipt, .. } => {
                        receipt
                    }
                    _ => unreachable!("Applied entry retains its proof"),
                };
                let report_slot = match journal.catalog_entry_outcome(entry) {
                    ExternalMutationOutcome::KnownCommitted { receipt, .. } => receipt.reclamation,
                    _ => unreachable!("Applied entry retains its receipt"),
                };
                let reclamation_owner = Arc::clone(&self.runtime);
                let target =
                    CatalogTableName::new(payload.namespace.clone(), payload.table.clone());
                let result = crate::commit::snapshot_lifecycle_helpers::reclamation::reclaim(
                    reclamation_owner.as_ref(),
                    target,
                    &retention,
                    &marker,
                    &proof,
                    original,
                )
                .await;
                record_reclamation_result(journal, entry, &report_slot, refresh, Ok(result));
                return Ok(public_outcome(journal.catalog_entry_outcome(entry)));
            }
            return Ok(finish(outcome));
        }
    }
}

/// Pure first-party fixed geometry from the same metadata execution factory.
/// No catalog instance, route, credential, lease, Work, or network is created.
pub fn metadata_maintenance_io_geometry() -> Result<
    novarocks_connector_api::connector::ConnectorMetadataMaintenanceIoGeometry,
    ConnectorError,
> {
    // Exact original io_requests, not the cleanup object bound or a new
    // semaphore. Header/F costs exclude borrowed SDK/cache/private graphs.
    let io = std::num::NonZeroUsize::new(OperationLimits::default().io_requests as usize)
        .ok_or_else(|| internal("metadata operation I/O inventory is empty"))?;
    let fixed = std::mem::size_of::<MaintenanceEngine>()
        .checked_add(std::mem::size_of::<MetadataExecutionInput>())
        .and_then(|n| n.checked_add(metadata_execution_future_bytes(make_metadata_execution)))
        .and_then(|n| n.checked_add(execution::fixed_backing_bytes()))
        .and_then(|n| n.checked_add(observation::fixed_backing_bytes()?))
        .and_then(|n| n.checked_add(IcebergCommitOperation::fixed_backing_bytes().ok()?))
        .and_then(|n| {
            n.checked_add(
                crate::fs_io::governed_writer_backing_bytes()
                    .ok()?
                    .checked_mul(io.get())?,
            )
        })
        .ok_or_else(|| internal("metadata source geometry overflow"))?;
    // Canonical plan/evidence String+Bytes and old/new conversion coexist.
    // Variable retention/journal plans are reserved from observed metadata
    // at their actual formation points, not hidden in this initial bound.
    let initial = 2usize
        .checked_mul(
            novarocks_connector_api::connector::MAX_CONNECTOR_METADATA_MAINTENANCE_CONNECTOR_PAYLOAD_BYTES,
        )
        .and_then(|n| {
            n.checked_add(
                2 * novarocks_connector_api::connector::MAX_CONNECTOR_METADATA_MAINTENANCE_MARKER_BYTES,
            )
        })
        .ok_or_else(|| internal("metadata initial payload geometry overflow"))?;
    Ok(
        novarocks_connector_api::connector::ConnectorMetadataMaintenanceIoGeometry::new(
            io,
            std::num::NonZeroU64::new(
                u64::try_from(fixed).map_err(|_| internal("metadata source geometry overflow"))?,
            )
            .unwrap(),
            std::num::NonZeroU64::new(
                u64::try_from(initial)
                    .map_err(|_| internal("metadata initial payload overflow"))?,
            )
            .unwrap(),
        ),
    )
}

impl ConnectorMetadataMaintenance for IcebergMetadataMaintenanceAdapter {
    fn refresh_snapshot_expiry_policy(
        &self,
    ) -> Result<ConnectorRefreshSnapshotExpiryPolicy, ConnectorError> {
        let config = self.runtime.control_state().configuration().maintenance;
        Ok(ConnectorRefreshSnapshotExpiryPolicy {
            retention_ms: config.refresh_snapshot_retention_ms,
            max_snapshots_to_expire: config.refresh_max_snapshots_to_expire,
        })
    }
    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }

    fn binding_key(&self) -> &LocalConnectorBindingKey {
        &self.key
    }

    fn plan_maintenance(
        &self,
        request: ConnectorMetadataMaintenancePlanningRequest,
    ) -> ConnectorMetadataMaintenanceFuture<'_, ConnectorMetadataMaintenancePlan> {
        Box::pin(async move {
            request.validate()?;
            self.ensure_owner(request.owner())?;
            let (namespace, table) = decode_base_table_target(request.operation().table())?;
            let operation = match request.operation() {
                ConnectorMetadataMaintenanceOperation::SetCurrentSnapshot { .. } => {
                    CatalogOperation::RollbackToSnapshot
                }
                ConnectorMetadataMaintenanceOperation::RemoveTableStatistics { .. } => {
                    CatalogOperation::DropExtendedStats
                }
                ConnectorMetadataMaintenanceOperation::ExpireTableVersions { .. } => {
                    CatalogOperation::ExpireSnapshots
                }
                ConnectorMetadataMaintenanceOperation::RewriteMetadataLayout { .. } => {
                    CatalogOperation::RewriteManifests
                }
            };
            self.runtime
                .novarocks_catalog()
                .admit(&CatalogAdmissionRequest::new(
                    operation,
                    CatalogTableName::new(namespace, table),
                ))
                .map_err(connector_unsupported)?;
            let (payload, intent_digest, summary) = self.plan_payload(&request).await?;
            let connector_payload = canonical_json(&payload, "Iceberg metadata maintenance plan")?;
            let plan = ConnectorMetadataMaintenancePlan::try_new(
                &request,
                intent_digest,
                summary,
                connector_payload,
            )?;
            Ok(plan)
        })
    }

    fn io_profile(
        &self,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorMetadataMaintenanceIoProfile,
        ConnectorError,
    > {
        let geometry = metadata_maintenance_io_geometry()?;
        let dependencies = self.runtime.metadata_action_initial_dependencies()?;
        novarocks_connector_api::connector::ConnectorMetadataMaintenanceIoProfile::from_geometry(
            geometry,
            dependencies,
        )
    }

    fn begin_execute(
        &self,
        request: ConnectorMetadataMaintenanceExecuteRequest,
    ) -> Result<ConnectorMetadataMaintenanceExecution, ConnectorError> {
        request.plan.validate()?;
        self.ensure_owner(request.plan.owner())?;
        let mut active = self
            .active
            .lock()
            .map_err(|_| internal("Maintenance active set poisoned"))?;
        if active.contains_key(&request.plan.operation_id()) {
            return Err(invalid(
                "Maintenance operation already has an active execution",
            ));
        }
        let payload = self.payload_for_plan(&request.plan)?;
        let row = Arc::new(MaintenanceExecution::new(
            request.plan.operation_id(),
            Arc::downgrade(&self.active),
        ));
        // The original active row exists before any physical future can be polled.
        let weak = Arc::downgrade(&row);
        let engine = Arc::clone(&self.engine);
        let future = Box::pin(make_metadata_execution(MetadataExecutionInput {
            engine,
            request,
            payload,
            weak,
        }));
        row.install(future);
        active.insert(row.operation, Arc::clone(&row));
        drop(active);
        Ok(ConnectorMetadataMaintenanceExecution::from_source(row))
    }

    fn begin_read_max_compactable_data_files(
        &self,
        request: ConnectorMaxCompactableDataFilesRequest,
        cpu: Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort>,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorMaxCompactableDataFilesExecution,
        ConnectorError,
    > {
        if request.table.owner() != &self.key.catalog_name {
            return Err(invalid("compaction observation has a foreign table owner"));
        }
        Ok(
            novarocks_connector_api::connector::ConnectorMaxCompactableDataFilesExecution::from_source(
                observation::ObservationSource::new(Arc::clone(&self.engine), request, cpu),
            ),
        )
    }

    fn read_max_compactable_data_files(
        &self,
        request: ConnectorMaxCompactableDataFilesRequest,
    ) -> ConnectorMetadataMaintenanceFuture<'_, ConnectorMaxCompactableDataFiles> {
        Box::pin(async move {
            let (namespace, table_name) = decode_base_table_target(&request.table)?;
            // The observation feeds a maintenance decision, so it must see the
            // current table state rather than a cached generation snapshot.
            self.runtime
                .control_state()
                .invalidate_table_cache(&namespace, &table_name);
            let physical = self
                .runtime
                .load_table_for_request_async(&namespace, &table_name, &request.context)
                .await
                .map_err(|error| {
                    unavailable(format!("load Iceberg table for observation: {error}"))
                })?;
            let preserve_row_lineage =
                crate::schema_facts::row_lineage_enabled(physical.table.metadata());
            let table = physical.into_table();
            let stats = crate::commit::current_live_data_file_compaction_stats(
                &table,
                table.file_io(),
                preserve_row_lineage,
            )
            .await
            .map_err(|error| {
                if error.kind() == ConnectorErrorKind::Unsupported {
                    error
                } else {
                    unavailable(format!(
                        "observe Iceberg table {namespace}.{table_name} compaction groups: {error}"
                    ))
                }
            })?;
            let value = u64::try_from(stats.max_compactable_data_files).map_err(|_| {
                internal(format!(
                    "Iceberg table {namespace}.{table_name} compactable file count overflow"
                ))
            })?;
            Ok(ConnectorMaxCompactableDataFiles::new(Some(value)))
        })
    }
}

struct MetadataExecutionInput {
    engine: Arc<MaintenanceEngine>,
    request: ConnectorMetadataMaintenanceExecuteRequest,
    payload: IcebergMetadataMaintenancePlanPayloadV1,
    weak: Weak<MaintenanceExecution>,
}
async fn make_metadata_execution(
    input: MetadataExecutionInput,
) -> Result<ConnectorMetadataMaintenanceOutcome, ConnectorError> {
    let MetadataExecutionInput {
        engine,
        request,
        payload,
        weak,
    } = input;
    let outcome = match engine
        .execute_once(&request.plan, &payload, &request.context, &weak)
        .await
    {
        // Expiry creates no artifacts. Only local preparation errors escape
        // execute_once. Once handed off, the journal supplies the outcome.
        Err(error) if payload.max_snapshots_to_expire.is_some() => return Ok(rejected(error)),
        result => result?,
    };
    engine
        .reconcile_unknown(&request.plan, outcome, &request.context)
        .await
}
fn metadata_execution_future_bytes<I, F>(_: fn(I) -> F) -> usize {
    std::mem::size_of::<F>()
}

#[path = "metadata_maintenance/execution.rs"]
mod execution;
#[path = "metadata_maintenance/recovery.rs"]
mod recovery;
use execution::MaintenanceExecution;
use novarocks_connector_api::connector::{REMOVE_TABLE_STATISTICS_KIND, SET_CURRENT_SNAPSHOT_KIND};
use recovery::MetadataEdit;

// The original journal retains candidate descriptors even for Unknown. This
// state is process-local and is never reconstructed from a wire-only marker.
#[derive(Clone)]
pub(crate) struct MaintenancePublication {
    receipt: ConnectorMetadataMaintenanceReceipt,
    retired: Option<Arc<RetentionPlan>>,
    refresh: Option<RefreshAttempt>,
    artifact_cleanup: Option<(
        IcebergCommitOperation,
        Vec<crate::commit::model::ObjectIdentity>,
    )>,
    reclamation: Arc<Mutex<Option<ReclamationReport>>>,
}
fn project_commit_failure(
    outcome: ExternalMutationOutcome<ConnectorMetadataMaintenanceReceipt>,
    operation: CommitOperation,
) -> ExternalMutationOutcome<ConnectorMetadataMaintenanceReceipt> {
    match outcome {
        ExternalMutationOutcome::KnownUncommitted { failure, cleanup } => {
            ExternalMutationOutcome::KnownUncommitted {
                failure: project_maintenance_commit_failure(
                    operation,
                    CommitFailureDisposition::KnownUncommitted,
                    failure,
                ),
                cleanup,
            }
        }
        ExternalMutationOutcome::CommitUnknown { failure, evidence } => {
            ExternalMutationOutcome::CommitUnknown {
                failure: project_maintenance_commit_failure(
                    operation,
                    CommitFailureDisposition::Unknown,
                    failure,
                ),
                evidence,
            }
        }
        committed => committed,
    }
}

fn public_outcome(
    outcome: ExternalMutationOutcome<MaintenancePublication>,
) -> ExternalMutationOutcome<ConnectorMetadataMaintenanceReceipt> {
    match outcome {
        ExternalMutationOutcome::KnownCommitted {
            cleanup,
            effect,
            receipt,
            finalization,
        } => {
            let mut cleanup = cleanup;
            let report = receipt
                .reclamation
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            let mut public = receipt.receipt;
            if let Some(report) = report {
                let mut summary = public.summary();
                summary.cleanup_succeeded = report.deleted.total() as u64;
                summary.cleanup_failed = report.failed.total() as u64;
                match ConnectorMetadataMaintenanceReceipt::try_new(
                    public.descriptor().clone(),
                    public.incarnation(),
                    public.operation_id(),
                    public.operation_kind(),
                    public.request_digest(),
                    public.plan_digest(),
                    public.intent_digest(),
                    summary,
                    public.connector_payload().clone(),
                ) {
                    Ok(enriched) => public = enriched,
                    Err(error) => {
                        if matches!(cleanup, ExternalMutationFinalization::Complete) {
                            cleanup =
                                ExternalMutationFinalization::Failed(connector_failure(&error));
                        }
                    }
                }
            }
            ExternalMutationOutcome::KnownCommitted {
                cleanup,
                effect,
                receipt: public,
                finalization,
            }
        }
        ExternalMutationOutcome::KnownUncommitted { failure, cleanup } => {
            ExternalMutationOutcome::KnownUncommitted { failure, cleanup }
        }
        ExternalMutationOutcome::CommitUnknown { failure, evidence } => {
            ExternalMutationOutcome::CommitUnknown { failure, evidence }
        }
    }
}

struct UpdateStart {
    initial: crate::loaded_table::IcebergPhysicalTable,
    keep: Option<u32>,
    policy: Option<RetryPolicy>,
}

#[derive(Clone, Copy)]
struct RefreshAttempt {
    operation: ConnectorMutationOperationId,
    attempt: u64,
}

impl RefreshAttempt {
    fn new(plan: &ConnectorMetadataMaintenancePlan, ordinal: u32) -> Self {
        Self {
            operation: plan.operation_id(),
            attempt: u64::from(ordinal) + 1,
        }
    }

    fn enabled(self, metadata: &crate::iceberg::spec::TableMetadata) -> bool {
        let enabled =
            crate::storage_inspector::maintenance_enabled(metadata.properties()) != Some(false);
        if !enabled {
            self.prepared("table_disabled", None);
        }
        enabled
    }

    fn prepared(self, reason: &str, removed: Option<usize>) {
        tracing::info!(
            "{} {}",
            novarocks_observation_markers::MV_REFRESH_SNAPSHOT_EXPIRY_PREPARED,
            serde_json::json!({
                "operation_id": hex_encode(self.operation.to_bytes()),
                "attempt": self.attempt,
                "reason": reason,
                "planned_removed_snapshots": optional_count(removed),
            })
        );
    }

    fn reclaimed(self, report: Option<&ReclamationReport>) {
        tracing::info!(
            "{} {}",
            novarocks_observation_markers::MV_REFRESH_SNAPSHOT_EXPIRY_RECLAMATION,
            serde_json::json!({
                "operation_id": hex_encode(self.operation.to_bytes()),
                "attempt": self.attempt,
                "deleted_files": optional_count(report.map(|r| r.deleted.total())),
                "failed_files": optional_count(report.map(|r| r.failed.total())),
            })
        );
    }
}

fn optional_count(value: Option<usize>) -> serde_json::Value {
    value.map_or_else(|| serde_json::Value::from(""), serde_json::Value::from)
}

fn record_reclamation_result(
    journal: &PublicationJournal<MaintenancePublication>,
    entry: crate::commit::attempt::observation::JournalEntryRef,
    slot: &Mutex<Option<ReclamationReport>>,
    refresh: Option<RefreshAttempt>,
    result: std::result::Result<ReclamationReport, String>,
) {
    if let Some(attempt) = refresh {
        attempt.reclaimed(result.as_ref().ok());
    }
    let failure = match result {
        Ok(report) => {
            let failure = report.diagnostic_failure();
            *slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(report);
            failure
        }
        Err(message) => Some(unavailable(format!(
            "Reclamation bridge exited without a complete progress report: {message}"
        ))),
    };
    if let Some(error) = failure {
        journal.record_entry_cleanup(
            entry,
            ExternalMutationFinalization::Failed(connector_failure(&error)),
        );
    }
}

struct ReceiptSeed {
    descriptor: CatalogConnectorBinding,
    incarnation: novarocks_connector_types::LocalConnectorBindingEpoch,
    plan: ConnectorMetadataMaintenancePlan,
}
impl ReceiptSeed {
    fn for_request(
        &self,
        request: &FrozenRequest,
        summary: ConnectorMetadataMaintenanceReceiptSummary,
    ) -> Result<ConnectorMetadataMaintenanceReceipt, ConnectorError> {
        let BaseIdentity::Existing {
            parent,
            metadata_location,
            ..
        } = request.base()
        else {
            return Err(invalid("Maintenance requires an existing table base"));
        };
        let descriptor =
            crate::commit::publication_descriptor::PublicationDescriptor::frozen(request)
                .map_err(iceberg_error)?;
        let attempt = request.artifacts().attempt();
        ConnectorMetadataMaintenanceReceipt::try_new(
            self.descriptor.clone(),
            self.incarnation,
            self.plan.operation_id(),
            self.plan.operation_kind(),
            self.plan.request_digest(),
            self.plan.plan_digest(),
            self.plan.intent_digest(),
            summary,
            canonical_json(
                &IcebergMetadataMaintenanceReceiptV1 {
                    version: PAYLOAD_VERSION,
                    snapshot_id: request.ref_snapshot_after("main").or(*parent),
                    attempt_id_hex: hex_encode(attempt.nonce_bytes()),
                    attempt_ordinal: attempt.ordinal(),
                    base_snapshot_id: *parent,
                    metadata_location_digest_hex: hex_encode(metadata_location_digest(Some(
                        metadata_location,
                    ))),
                    frozen_request_digest_hex: hex_encode(descriptor.fingerprint),
                },
                "maintenance receipt",
            )?,
        )
    }
}
/// Only manifest rewrites can operate on ref heads alone.
fn maintenance_snapshot_loading(operation_kind: &str) -> SnapshotLoading {
    if operation_kind == novarocks_connector_api::connector::REWRITE_METADATA_LAYOUT_KIND {
        SnapshotLoading::Refs
    } else {
        SnapshotLoading::All
    }
}

fn rewrite_summary(
    request: &FrozenRequest,
) -> crate::iceberg::Result<ConnectorMetadataMaintenanceReceiptSummary> {
    let mut summary = ConnectorMetadataMaintenanceReceiptSummary::default();
    for update in request.updates() {
        if let crate::iceberg::TableUpdate::AddSnapshot { snapshot } = update {
            let properties = &snapshot.summary().additional_properties;
            let metrics = execute_metrics(properties)?;
            summary.rewritten_items = metrics.rewritten;
            summary.added_items = metrics.added;
            summary.manifest_rewrite_metrics = Some(metrics);
        }
    }
    Ok(summary)
}
fn connector_failure(error: &ConnectorError) -> ConnectorMutationFailure {
    attempt::before_send_failure(&as_iceberg_error(error.clone()))
}
fn rejected(error: ConnectorError) -> ExternalMutationOutcome<ConnectorMetadataMaintenanceReceipt> {
    ExternalMutationOutcome::KnownUncommitted {
        failure: connector_failure(&error),
        cleanup: ExternalMutationFinalization::Complete,
    }
}
fn as_iceberg_error(error: ConnectorError) -> crate::iceberg::Error {
    crate::iceberg::Error::new(crate::iceberg::ErrorKind::Unexpected, error.to_string())
        .with_source(error)
}
fn iceberg_error(error: crate::iceberg::Error) -> ConnectorError {
    // Preserve typed cancellation/deadline facts instead of classifying text.
    let failure = attempt::before_send_failure(&error);
    let kind = match failure.kind() {
        ConnectorMutationFailureKind::Cancelled => ConnectorErrorKind::Cancelled,
        ConnectorMutationFailureKind::DeadlineExceeded => ConnectorErrorKind::DeadlineExceeded,
        ConnectorMutationFailureKind::Unsupported => ConnectorErrorKind::Unsupported,
        ConnectorMutationFailureKind::InvalidRequest | ConnectorMutationFailureKind::Conflict => {
            ConnectorErrorKind::InvalidRequest
        }
        _ => ConnectorErrorKind::Unavailable,
    };
    ConnectorError::new(kind, error.to_string())
}
fn deadline(message: &str) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::DeadlineExceeded, message)
}
fn now_ms() -> Result<i64, ConnectorError> {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| internal(e.to_string()))?
            .as_millis(),
    )
    .map_err(|_| internal("Maintenance clock overflow"))
}

fn decode_base_table_target(
    handle: &novarocks_connector_types::ConnectorTableHandle,
) -> Result<(String, String), ConnectorError> {
    let target = decode_base_table(handle)?;
    Ok((target.namespace, target.table))
}

fn decode_base_table(
    handle: &novarocks_connector_types::ConnectorTableHandle,
) -> Result<IcebergTablePayload, ConnectorError> {
    let target: IcebergTablePayload = crate::metadata_json::from_slice(handle.payload())
        .map_err(|error| invalid(format!("decode Iceberg maintenance table handle: {error}")))?;
    if target.metadata_table_type.is_some() {
        return Err(invalid(
            "Iceberg metadata maintenance requires a base table handle",
        ));
    }
    Ok(target)
}

fn validate_payload_for_plan(
    plan: &ConnectorMetadataMaintenancePlan,
    payload: &IcebergMetadataMaintenancePlanPayloadV1,
) -> Result<(), ConnectorError> {
    let valid_purpose = match payload.operation_kind.as_str() {
        novarocks_connector_api::connector::EXPIRE_TABLE_VERSIONS_KIND => {
            payload.older_than_ms.is_some()
                && match (payload.max_snapshots_to_expire, payload.retain_last) {
                    (Some(batch), None) => {
                        payload.older_than_ms.is_some_and(|ms| ms >= 0)
                            && batch > 0
                            && batch <= i32::MAX as u32
                            && payload.mv_role.is_some()
                            && !payload.clean_expired_metadata
                    }
                    (None, Some(keep)) => keep > 0,
                    _ => false,
                }
        }
        SET_CURRENT_SNAPSHOT_KIND
        | REMOVE_TABLE_STATISTICS_KIND
        | novarocks_connector_api::connector::REWRITE_METADATA_LAYOUT_KIND => {
            payload.max_snapshots_to_expire.is_none()
                && payload.retain_last.is_none()
                && payload.older_than_ms.is_none()
                && !payload.clean_expired_metadata
        }
        _ => false,
    };
    if payload.version != PLAN_PAYLOAD_VERSION
        || !valid_purpose
        || (payload.rollback_snapshot_id.is_some()
            != (payload.operation_kind == SET_CURRENT_SNAPSHOT_KIND))
        || (payload.mv_role.is_some()
            && matches!(
                payload.operation_kind.as_str(),
                SET_CURRENT_SNAPSHOT_KIND | REMOVE_TABLE_STATISTICS_KIND
            ))
        || payload.table_uuid.is_empty()
        || payload.operation_kind != plan.operation_kind()
        || payload.evaluation_time_ms <= 0
        || intent_digest(payload)? != plan.intent_digest()
    {
        return Err(invalid(
            "Iceberg metadata maintenance plan payload does not match SPI plan",
        ));
    }
    Ok(())
}

fn intent_digest(
    payload: &IcebergMetadataMaintenancePlanPayloadV1,
) -> Result<[u8; 32], ConnectorError> {
    let mut hasher = Sha256::new();
    hasher.update(STATE_DOMAIN);
    hasher.update(canonical_json(payload, "maintenance immutable intent")?);
    Ok(hasher.finalize().into())
}

fn metadata_location_digest(value: Option<&str>) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(STATE_DOMAIN);
    digest_bytes(&mut hasher, value.unwrap_or_default().as_bytes());
    hasher.finalize().into()
}

fn identity_digest(
    descriptor: &CatalogConnectorBinding,
    key: &LocalConnectorBindingKey,
    plan: &ConnectorMetadataMaintenancePlan,
) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(IDENTITY_DOMAIN);
    digest_bytes(&mut hasher, descriptor.connector_name.as_str().as_bytes());
    digest_bytes(&mut hasher, descriptor.catalog_name.as_str().as_bytes());
    hasher.update(key.incarnation.to_bytes());
    hasher.update(plan.operation_id().to_bytes());
    digest_bytes(&mut hasher, plan.operation_kind().as_bytes());
    hasher.update(plan.request_digest());
    hasher.update(plan.plan_digest());
    hasher.finalize().into()
}

fn canonical_json<T: Serialize>(value: &T, label: &str) -> Result<Bytes, ConnectorError> {
    serde_json::to_vec(value)
        .map(Bytes::from)
        .map_err(|error| internal(format!("encode {label}: {error}")))
}

fn decode_canonical_json<T>(payload: &[u8], label: &str) -> Result<T, ConnectorError>
where
    T: Serialize + for<'de> Deserialize<'de>,
{
    let decoded: T = serde_json::from_slice(payload)
        .map_err(|error| invalid(format!("decode {label}: {error}")))?;
    if canonical_json(&decoded, label)?.as_ref() != payload {
        return Err(invalid(format!("{label} is not canonical JSON v1")));
    }
    Ok(decoded)
}

fn hex_encode(bytes: impl AsRef<[u8]>) -> String {
    const ALPHABET: &[u8; 16] = b"0123456789abcdef";
    let bytes = bytes.as_ref();
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        encoded.push(ALPHABET[(byte >> 4) as usize] as char);
        encoded.push(ALPHABET[(byte & 0x0f) as usize] as char);
    }
    encoded
}

fn digest_bytes(hasher: &mut Sha256, value: &[u8]) {
    hasher.update((value.len() as u64).to_be_bytes());
    hasher.update(value);
}

fn invalid(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message.into())
}

fn unavailable(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::Unavailable, message.into())
}

fn internal(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::Internal, message.into())
}

#[cfg(test)]
fn hex_decode(value: &str) -> Option<Vec<u8>> {
    if value.len() & 1 != 0 {
        return None;
    }
    fn nibble(byte: u8) -> Option<u8> {
        match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            _ => None,
        }
    }
    let mut decoded = Vec::with_capacity(value.len() / 2);
    for pair in value.as_bytes().chunks(2) {
        decoded.push((nibble(pair[0])? << 4) | nibble(pair[1])?);
    }
    Some(decoded)
}

#[cfg(test)]
#[path = "metadata_maintenance/tests/mod.rs"]
mod tests;
