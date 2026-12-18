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

//! The coordinator-only Iceberg write session control.
//!
//! `begin_write` completes admission and freezes the recipe with no external
//! side effect. `finish_write` validates a *complete* prepared write set and
//! performs exactly one external snapshot commit. `abort_write` is the
//! known-uncommitted release, and `reconcile_write` resolves an unknown
//! outcome by read-only adjudication against a durable snapshot marker.
//!
//! The commit verdicts are the provider's existing ones and are deliberately
//! not softened here:
//!
//! * a definite catalog refusal is `KnownUncommitted` and authorizes cleanup;
//! * a proven publication is `KnownCommitted`;
//! * a finalization failure after a proven publication stays `KnownCommitted`
//!   with a failed finalization, never a retryable commit;
//! * anything else — a timeout, a reset connection, a runtime-bridge failure —
//!   is `CommitUnknown`, keeps every staged object in place, and returns
//!   recovery evidence. Marker absence during reconciliation is *not* proof of
//!   non-commit, so an unresolved session stays unknown.

mod logical_rows;
pub(crate) use publication::WriteStatisticsPreparer;
pub(in crate::commit) mod publication;
#[cfg(test)]
pub(crate) use publication::observed_materialized_staging_fixture;

// Design: ADR-0177 (docs/adr/ADR-0177-attempt-local-maintenance-inputs-and-single-rewrite-plan.md)
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use bytes::Bytes;
use novarocks_connector_api::connector::write_stack::session::{
    ConnectorMutationContributionGroup, ConnectorWriteBeginRequest, ConnectorWriteFinishRequest,
    ConnectorWriteFinishRequestRef, ConnectorWriteSessionAbortRequest, ConnectorWriteSessionFlavor,
    ConnectorWriteSessionPlan, ConnectorWriteSessionReconcileRequest, ConnectorWriteTargetPlan,
};
use novarocks_connector_api::connector::write_stack::{
    ConnectorCommitFragment, ConnectorManagedPublicationShape, ConnectorWriteAbortProduction,
    ConnectorWriteFinishPublication, ConnectorWriteNeededReady, ConnectorWriteProductionProof,
    ConnectorWritePublicationCompletion, ConnectorWriteQueryIdentity, WriteStatisticsContract,
};
use novarocks_connector_api::connector::{
    ConnectorMutationFailure, ConnectorMutationFailureKind, ConnectorPayloadRetentionGuard,
    ConnectorRequestContext, ConnectorWriteAbortOutcome, ConnectorWriteAdmissionPurpose,
    ConnectorWriteBaseVersion, ConnectorWriteInputRequest, ConnectorWriteReceipt,
    ExternalMutationEffect, ExternalMutationEvidence, ExternalMutationFinalization,
    ExternalMutationOutcome,
};
use novarocks_connector_api::connector::{
    StatisticsArtifactIdentity, StatisticsRequiredAggregation,
};
use novarocks_connector_types::StatisticsScanColumn;
use novarocks_connector_types::WriteTargetOrdinal;
use novarocks_connector_types::{
    CatalogHandle, ConnectorError, ConnectorErrorKind, ConnectorInstanceDescriptor,
    ConnectorMutationOperationId, ConnectorProviderBindingKey, ConnectorWriteFieldBinding,
    ConnectorWriteFieldRequest, ConnectorWriteFieldToken, ConnectorWriteInputShape,
    ProviderBindingEpoch,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::catalog::error::CatalogOutcome;
use crate::commit::model::{CommitOperation, CommitStyle};
use crate::commit::write_stack::domain::{
    ClaimedWriteFinish, IcebergArtifactPartition, IcebergCommitArtifact, IcebergCommitFragment,
    IcebergCreationScope, IcebergDataBranchRecipe, IcebergDocumentPublicationFacts,
    IcebergEmptyWriteDecision, IcebergMutationReadRecipe, IcebergMutationSnapshot,
    IcebergWriteCommitSession, IcebergWriteFlavor, IcebergWriteSessionId, IcebergWriteSessionState,
    IcebergWriteTableFacts, IcebergWriterOutput, corrupt, invalid,
};
use crate::commit::write_stack::flavor::{
    IcebergSessionFlavorPlan, IcebergSessionMaterial, plan_distributed_rewrite_branches,
    plan_document_publication_branches, plan_ordinary_branches, plan_row_mutation_branches,
};
use crate::commit::write_stack::planning::{IcebergBranchSessionPlanInput, plan_branch_session};
use crate::commit::write_stack::receiving::IcebergReceiving;
use crate::commit::write_stack::runtime::IcebergWriteAdapter;
use crate::commit::{CommitOpKind, WrittenFile};
use crate::iceberg::spec::{DataContentType, DataFileFormat, TableMetadata};
use crate::metadata_context::IcebergMetadataContext;
use crate::write_descriptor::decode_partition_descriptor;

/// The snapshot summary property that makes a session's publication provable
/// after an unknown outcome. Without a durable marker, reconciliation could
/// only guess, and a guess would either double-commit or strand data.
pub const ICEBERG_WRITE_SESSION_MARKER_PROPERTY: &str = "novarocks.write.session.v1";
pub(crate) const MANAGED_REPARTITION_EFFECT_SUMMARY_KEY: &str =
    "novarocks.write.managed-repartition-effect.v1";

/// The evidence schema version this control produces and accepts.
pub const ICEBERG_WRITE_SESSION_EVIDENCE_VERSION: u16 = 5;

/// The operation-kind tag on the evidence envelope.
pub const ICEBERG_WRITE_SESSION_OPERATION_KIND: &str = "iceberg.connector_write_session.v1";

#[cfg(novarocks_dev_controls)]
fn emit_iceberg_write_phase_marker(
    slot: Option<&crate::test_observation::IcebergObservationSlot>,
    context: &ConnectorRequestContext,
    session_id: IcebergWriteSessionId,
    attempt: usize,
    phase: &str,
    started: std::time::Instant,
) {
    let Some(slot) = slot else {
        return;
    };
    slot.operation_identity(phase, context);
    slot.writer(session_id.to_bytes(), Some(context), || {
        println!(
            "{}",
            iceberg_write_phase_marker(session_id, attempt, phase, started.elapsed().as_millis())
        );
        let _ = std::io::Write::flush(&mut std::io::stdout());
    });
}

#[cfg(any(test, novarocks_dev_controls))]
fn iceberg_write_phase_marker(
    session_id: IcebergWriteSessionId,
    attempt: usize,
    phase: &str,
    elapsed_ms: u128,
) -> String {
    format!(
        "{} session_id={session_id} attempt={attempt} phase={phase} elapsed_ms={elapsed_ms}",
        novarocks_observation_markers::ICEBERG_WRITE_PHASE
    )
}

fn unavailable(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::Unavailable, message.into())
        .with_retryable_before_progress()
}

fn internal(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::Internal, message.into())
}

fn failure(
    kind: ConnectorMutationFailureKind,
    message: impl Into<String>,
) -> ConnectorMutationFailure {
    ConnectorMutationFailure::new(kind, message.into())
}

fn add_finalization_failure(
    finalization: ExternalMutationFinalization,
    message: impl Into<String>,
) -> ExternalMutationFinalization {
    let message = message.into();
    let message = match finalization {
        ExternalMutationFinalization::Complete => message,
        ExternalMutationFinalization::Failed(previous) => {
            format!("{}; {message}", previous.message())
        }
    };
    ExternalMutationFinalization::Failed(failure(ConnectorMutationFailureKind::Internal, message))
}

fn unprojected_committed_receipt() -> ConnectorWriteReceipt {
    // A fixed empty payload is structurally within the SPI receipt bound. It
    // preserves a proven publication whose version projection failed.
    ConnectorWriteReceipt::try_new(Bytes::new())
        .expect("a fixed empty write receipt is within the SPI payload bound")
}

fn committed_write_receipt(
    snapshot_id: i64,
    resulting_row_count: Option<u64>,
    committed_partitioning: Option<
        novarocks_connector_api::connector::ConnectorCommittedPartitioning,
    >,
    output_facts: Option<crate::write_codec::IcebergWrittenOutputFacts>,
    finalization: ExternalMutationFinalization,
) -> (ConnectorWriteReceipt, ExternalMutationFinalization) {
    match crate::write_codec::connector_write_receipt_with_partitioning_and_output_facts(
        snapshot_id,
        resulting_row_count,
        committed_partitioning,
        output_facts,
    ) {
        Ok(receipt) => (receipt, finalization),
        Err(error) => {
            // The catalog verdict is already committed. A rich receipt is a
            // finalization projection, so its failure cannot authorize a
            // retry or cleanup. The minimal snapshot receipt is infallible for
            // an i64 snapshot id and keeps the committed verdict representable.
            let receipt = crate::write_codec::connector_write_receipt_with_partitioning(
                snapshot_id,
                None,
                None,
            )
            .expect("a committed Iceberg snapshot id always forms a minimal write receipt");
            (
                receipt,
                add_finalization_failure(
                    finalization,
                    format!("project committed Iceberg write receipt: {error}"),
                ),
            )
        }
    }
}

use publication::RecoveryPayload as IcebergWriteSessionEvidenceV5;

#[cfg(test)]
pub(crate) fn decode_write_recovery_facts_for_test(
    evidence: &ExternalMutationEvidence,
) -> Result<serde_json::Value, ConnectorError> {
    let payload: IcebergWriteSessionEvidenceV5 =
        serde_json::from_slice(evidence.provider_payload().as_ref())
            .map_err(|error| corrupt(error.to_string()))?;
    serde_json::to_value(payload).map_err(|error| corrupt(error.to_string()))
}

/// The coordinator-only Iceberg write authority of one exact catalog generation.
// Design: ADR-0136 (docs/adr/ADR-0136-ordinary-aggregate-statistics-dataflow.md)
pub struct IcebergWriteSessionControl {
    #[cfg(novarocks_dev_controls)]
    observation_slot: Option<crate::test_observation::IcebergObservationSlot>,
    key: ConnectorProviderBindingKey,
    descriptor: ConnectorInstanceDescriptor,
    adapter: IcebergWriteAdapter,
    runtime: Arc<IcebergMetadataContext>,
}

pub(crate) fn freeze_writer_output(
    properties: &std::collections::HashMap<String, String>,
    config: crate::catalog_config::IcebergCatalogWriteConfig,
) -> Result<IcebergWriterOutput, ConnectorError> {
    use crate::commit::data_writer::{
        DEFAULT_PARQUET_ROW_GROUP_SIZE_BYTES, TARGET_FILE_SIZE_BYTES_PROPERTY, positive_table_bytes,
    };

    let row_group_size = crate::commit::data_writer::parquet_row_group_size_bytes(properties)
        .map_err(corrupt)?
        .unwrap_or(DEFAULT_PARQUET_ROW_GROUP_SIZE_BYTES);
    let target_file_size = positive_table_bytes(properties, TARGET_FILE_SIZE_BYTES_PROPERTY)
        .map_err(corrupt)?
        .unwrap_or(config.target_file_size_bytes);
    IcebergWriterOutput::try_new(
        crate::delete_file::IcebergFileFormat::Parquet,
        parquet::basic::Compression::SNAPPY,
        row_group_size,
        target_file_size,
        config.max_partitions_per_writer,
    )
}

impl IcebergWriteSessionControl {
    #[cfg(test)]
    pub(super) fn adapter_for_test(&self) -> &IcebergWriteAdapter {
        &self.adapter
    }

    #[cfg(test)]
    pub(super) async fn begin_rewrite_with_scope_for_test(
        &self,
        request: ConnectorWriteBeginRequest,
        capture: &novarocks_connector_api::connector::ConnectorOriginalResultScope,
    ) -> Result<ConnectorWriteSessionPlan, ConnectorError> {
        self.begin_write_original_with_rewrite_scope(request, Some(capture))
            .await
    }

    #[cfg(novarocks_dev_controls)]
    pub fn with_test_observation(
        mut self,
        slot: Option<crate::test_observation::IcebergObservationSlot>,
    ) -> Self {
        self.observation_slot = slot;
        self
    }

    pub fn new(
        descriptor: ConnectorInstanceDescriptor,
        incarnation: ProviderBindingEpoch,
        catalog_handle: CatalogHandle,
        runtime: Arc<IcebergMetadataContext>,
    ) -> Self {
        let key = ConnectorProviderBindingKey {
            instance_id: descriptor.instance_id.clone(),
            incarnation,
        };
        let adapter = crate::commit::write_stack::runtime::build_write_adapter(
            descriptor.clone(),
            catalog_handle,
        );
        Self {
            #[cfg(novarocks_dev_controls)]
            observation_slot: None,
            key,
            descriptor,
            adapter,
            runtime,
        }
    }

    pub const fn binding_key(&self) -> &ConnectorProviderBindingKey {
        &self.key
    }

    pub const fn runtime(&self) -> &Arc<IcebergMetadataContext> {
        &self.runtime
    }
}

/// Reject a request whose attempt is already cancelled or past its deadline.
///
/// Callers use this both before staging work and immediately before the single
/// external catalog mutation send.
pub(crate) fn validate_context(context: &ConnectorRequestContext) -> Result<(), ConnectorError> {
    if context.is_cancelled() {
        return Err(ConnectorError::new(
            ConnectorErrorKind::Cancelled,
            "Iceberg write request was cancelled",
        ));
    }
    if std::time::Instant::now() >= context.deadline() {
        return Err(ConnectorError::new(
            ConnectorErrorKind::DeadlineExceeded,
            "Iceberg write request deadline elapsed",
        ));
    }
    Ok(())
}

fn validate_statistics_artifacts(
    handle: &IcebergWriteCommitSession,
    artifacts: &[novarocks_connector_api::connector::write_stack::WriteStatisticsArtifact],
) -> Result<Vec<novarocks_connector_api::connector::StatisticsArtifactDraft>, ConnectorError> {
    let expected = handle.statistics_expectations();
    let expected_pairs = expected
        .iter()
        .flat_map(|(target, identities)| {
            identities
                .iter()
                .cloned()
                .map(|identity| (*target, identity))
        })
        .collect::<BTreeSet<_>>();
    if artifacts.len() != expected_pairs.len() {
        return Err(invalid(
            "Iceberg write statistics artifact count does not match the sealed expectation set",
        ));
    }

    let mut observed = BTreeSet::new();
    let mut by_identity: BTreeMap<StatisticsArtifactIdentity, Vec<Bytes>> = BTreeMap::new();
    for artifact in artifacts {
        let (target, draft) = (artifact.target(), artifact.draft());
        let key = (target, draft.identity().clone());
        if !expected_pairs.contains(&key) || !observed.insert(key) {
            return Err(invalid(
                "Iceberg write statistics artifacts contain an unknown or duplicate target identity",
            ));
        }
        if draft.identity().blob_type() != crate::iceberg::puffin::APACHE_DATASKETCHES_THETA_V1 {
            return Err(invalid(
                "Iceberg write statistics contract produced an unsupported blob type",
            ));
        }
        novarocks_iceberg_functions::validate_compact_theta(draft.body())
            .map_err(|error| corrupt(error.to_string()))?;
        let estimate = novarocks_iceberg_functions::estimate_compact_theta(draft.body())
            .map_err(|error| corrupt(error.to_string()))?;
        validate_theta_properties(draft.properties(), estimate)?;
        by_identity
            .entry(draft.identity().clone())
            .or_default()
            .push(draft.body().clone());
    }
    if observed != expected_pairs {
        return Err(invalid(
            "Iceberg write statistics artifacts do not exactly match the sealed expectation set",
        ));
    }

    by_identity
        .into_iter()
        .map(|(identity, bodies)| {
            let body =
                novarocks_iceberg_functions::union_compact_theta(bodies.iter().map(Bytes::as_ref))
                    .map_err(|error| corrupt(error.to_string()))?;
            normalized_theta_artifact(identity, Bytes::from(body))
        })
        .collect()
}

#[cfg(test)]
pub(crate) fn written_file_from_fragment(
    fragment: &IcebergCommitFragment,
    metadata: &TableMetadata,
) -> Result<WrittenFile, ConnectorError> {
    publication::written_file_with_historical_partition(fragment, metadata, None)
}

fn validate_theta_properties(
    properties: &BTreeMap<String, String>,
    estimate: f64,
) -> Result<(), ConnectorError> {
    if properties
        .keys()
        .any(|property| property != crate::stats_loader::NDV_PROPERTY)
    {
        return Err(invalid(
            "Iceberg Theta write statistics contain an unsupported property",
        ));
    }
    if let Some(rendered) = properties.get(crate::stats_loader::NDV_PROPERTY) {
        let supplied = crate::stats_loader::parse_ndv_property(rendered).map_err(invalid)?;
        if supplied != crate::stats_loader::integer_ndv_estimate(estimate).map_err(invalid)? {
            return Err(invalid(
                "Iceberg Theta write statistics ndv property does not match its body",
            ));
        }
    }
    Ok(())
}

fn normalized_theta_artifact(
    identity: StatisticsArtifactIdentity,
    body: Bytes,
) -> Result<novarocks_connector_api::connector::StatisticsArtifactDraft, ConnectorError> {
    // Identity retains the original admitted holder across unions. The new
    // body and metadata keep that holder through their own clone/async exits.
    let retention =
        novarocks_connector_api::connector::ConnectorPayloadRetentionGuard::new(identity.clone());
    let estimate = novarocks_iceberg_functions::estimate_compact_theta(&body)
        .map_err(|error| corrupt(error.to_string()))?;
    novarocks_connector_api::connector::StatisticsArtifactDraft::try_new_with_guard(
        identity.input_fields().to_vec(),
        identity.blob_type(),
        body,
        BTreeMap::from([(
            crate::stats_loader::NDV_PROPERTY.to_string(),
            crate::stats_loader::integer_ndv_estimate(estimate)
                .map_err(invalid)?
                .to_string(),
        )]),
        retention,
    )
}

#[cfg(test)]
fn commit_proof_matches_eager_snapshot(
    proof: &crate::catalog::transaction::CommitProof,
    snapshot_id: i64,
    table_uuid: &str,
) -> bool {
    proof.snapshot_id == Some(snapshot_id)
        && proof
            .table_uuid
            .as_deref()
            .is_none_or(|observed| observed == table_uuid)
}

#[cfg(test)]
fn eager_proof_finalization(
    proof: &crate::catalog::transaction::CommitProof,
    snapshot_id: i64,
    table_uuid: &str,
) -> Option<ExternalMutationFinalization> {
    (!commit_proof_matches_eager_snapshot(proof, snapshot_id, table_uuid)).then(|| {
        ExternalMutationFinalization::Failed(failure(
            ConnectorMutationFailureKind::Internal,
            "Iceberg catalog commit proof does not match the eagerly staged snapshot",
        ))
    })
}

#[cfg(test)]
async fn artifacts_for_staged_snapshot(
    base: &crate::iceberg::table::Table,
    staged: &TableMetadata,
    target_ref: &str,
    op_kind: CommitOpKind,
    current: Vec<novarocks_connector_api::connector::StatisticsArtifactDraft>,
) -> Result<Vec<novarocks_connector_api::connector::StatisticsArtifactDraft>, ConnectorError> {
    let parent = crate::ref_snapshot::resolve_branch_head_snapshot_id(base.metadata(), target_ref)
        .map_err(invalid)?;
    artifacts_for_staged_metadata(
        base.metadata(),
        base.file_io(),
        parent,
        staged,
        target_ref,
        op_kind,
        current,
    )
    .await
}

async fn artifacts_for_staged_metadata(
    base: &TableMetadata,
    file_io: &crate::iceberg::io::FileIO,
    parent_id: Option<i64>,
    staged_metadata: &TableMetadata,
    target_ref: &str,
    op_kind: CommitOpKind,
    current: Vec<novarocks_connector_api::connector::StatisticsArtifactDraft>,
) -> Result<Vec<novarocks_connector_api::connector::StatisticsArtifactDraft>, ConnectorError> {
    if current.is_empty() || op_kind == CommitOpKind::FullRefresh {
        return Ok(current);
    }
    let Some(parent_id) = parent_id else {
        return Ok(current);
    };
    let parent_is_empty = base
        .snapshot_by_id(parent_id)
        .and_then(|snapshot| {
            snapshot
                .summary()
                .additional_properties
                .get("total-records")
        })
        .and_then(|value| value.parse::<u64>().ok())
        == Some(0);
    if parent_is_empty {
        return Ok(current);
    }
    let Some(parent_statistics) = base.statistics_for_snapshot(parent_id) else {
        // A non-empty parent without an artifact for a field cannot prove
        // whole-table coverage for that field after append.
        return Ok(Vec::new());
    };
    let parent_bodies = crate::stats_loader::StatsLoader::load_theta_bodies_from_file(
        &parent_statistics.statistics_path,
        file_io,
    )
    .await
    .map_err(corrupt)?;
    let parent_snapshot = base
        .snapshot_by_id(parent_id)
        .ok_or_else(|| corrupt(format!("Iceberg parent snapshot {parent_id} is absent")))?;
    let current_snapshot = staged_metadata
        .snapshot_by_id(
            crate::ref_snapshot::resolve_branch_head_snapshot_id(staged_metadata, target_ref)
                .map_err(corrupt)?
                .ok_or_else(|| corrupt("staged Iceberg snapshot is absent"))?,
        )
        .ok_or_else(|| corrupt("staged Iceberg snapshot is absent"))?;
    let parent_schema = parent_snapshot
        .schema(base)
        .map_err(|error| corrupt(format!("resolve Iceberg parent statistics schema: {error}")))?;
    let current_schema = current_snapshot
        .schema(staged_metadata)
        .map_err(|error| corrupt(format!("resolve staged Iceberg statistics schema: {error}")))?;

    let mut merged = Vec::new();
    for artifact in current {
        let [field_id] = artifact.identity().input_fields() else {
            return Err(corrupt(
                "Iceberg Theta write artifact must identify exactly one field",
            ));
        };
        let compatible = match (
            parent_schema.field_by_id(*field_id),
            current_schema.field_by_id(*field_id),
        ) {
            (Some(parent), Some(current)) => parent.field_type == current.field_type,
            _ => false,
        };
        let Some(parent_body) = compatible.then(|| parent_bodies.get(field_id)).flatten() else {
            continue;
        };
        let body = novarocks_iceberg_functions::union_compact_theta([
            parent_body.as_slice(),
            artifact.body().as_ref(),
        ])
        .map_err(|error| corrupt(error.to_string()))?;
        merged.push(normalized_theta_artifact(
            artifact.identity().clone(),
            Bytes::from(body),
        )?);
    }
    Ok(merged)
}

/// Immutable inputs that survive an eager OCC conflict.
///
/// Writer fragments have already materialized the data files and ordinary
/// aggregation has already materialized the statistic bodies before this
/// owner enters the catalog attempt loop. A fresh attempt may rebuild only
/// attempt-bound metadata; it must never turn either value back into a source
/// that can reopen the user's data files or recompute the aggregate.
#[cfg(test)]
#[derive(Clone)]
struct ReusableEagerWriteInputs {
    files: Arc<[WrittenFile]>,
    statistics: Arc<[novarocks_connector_api::connector::StatisticsArtifactDraft]>,
}

#[cfg(test)]
impl ReusableEagerWriteInputs {
    fn new(
        files: Vec<WrittenFile>,
        statistics: Vec<novarocks_connector_api::connector::StatisticsArtifactDraft>,
    ) -> Self {
        Self {
            files: files.into(),
            statistics: statistics.into(),
        }
    }

    fn statistics_for_attempt(
        &self,
    ) -> Vec<novarocks_connector_api::connector::StatisticsArtifactDraft> {
        self.statistics.iter().cloned().collect()
    }
}

#[cfg(test)]
fn permits_fresh_eager_attempt(
    outcome: &CatalogOutcome<crate::catalog::transaction::CommitProof>,
    attempt: usize,
    max_attempts: usize,
    requires_frozen_base: bool,
) -> bool {
    matches!(
        outcome,
        CatalogOutcome::KnownUncommitted { failure }
            if failure.kind() == ConnectorMutationFailureKind::Conflict
                && attempt + 1 < max_attempts
                && !requires_frozen_base
    )
}

/// The write-session marker proves the session's commit during reconciliation.
/// Application document records are bound separately to the exact commit.
#[cfg(test)]
pub(crate) fn session_snapshot_properties(
    handle: &IcebergWriteCommitSession,
) -> Result<BTreeMap<String, String>, ConnectorError> {
    session_snapshot_properties_for_commit(handle)
}

fn session_snapshot_properties_for_commit(
    handle: &IcebergWriteCommitSession,
) -> Result<BTreeMap<String, String>, ConnectorError> {
    let mut properties = BTreeMap::new();
    properties.insert(
        ICEBERG_WRITE_SESSION_MARKER_PROPERTY.to_string(),
        handle.session_id().to_string(),
    );
    Ok(properties)
}

/// The frozen input file set a selected-rewrite commit replaces.
///
/// Present exactly when the session commits as a rewrite. The set comes off the
/// session, not off the fragments: the commit action asserts that the frozen
/// inputs are still live and retires all of them in one snapshot, and a group
/// whose rows were all compacted away stages no artifact at all while still
/// having to be retired.
#[cfg(test)]
pub(crate) fn selected_rewrite_files(
    handle: &IcebergWriteCommitSession,
) -> Option<crate::commit::selected_rewrite::SelectedRewriteFiles> {
    if handle.commit_op_kind() != CommitOpKind::SelectedRewrite {
        return None;
    }
    let frozen = handle.frozen_rewrite_input();
    Some(crate::commit::selected_rewrite::SelectedRewriteFiles {
        data_paths: frozen.data_paths().clone(),
        delete_paths: frozen.delete_paths().clone(),
    })
}

fn decode_partition_values(
    partition: &IcebergArtifactPartition,
    metadata: &TableMetadata,
) -> Result<crate::iceberg::spec::Struct, ConnectorError> {
    decode_partition_descriptor(
        Some(partition.descriptor().clone()),
        partition.partition_spec_id(),
        metadata,
    )
    .map_err(|error| corrupt(error.detail_message()))
}

fn fresh_projection_map<T>(
    count: usize,
) -> Result<std::collections::HashMap<i32, T>, ConnectorError> {
    let mut result = std::collections::HashMap::new();
    result.try_reserve(count).map_err(|_| {
        ConnectorError::new(
            ConnectorErrorKind::ResourceExhausted,
            "Iceberg staged metric map allocation failed",
        )
    })?;
    Ok(result)
}

fn unsigned_counts(
    counts: &BTreeMap<i32, i64>,
) -> Result<std::collections::HashMap<i32, u64>, ConnectorError> {
    let mut result = fresh_projection_map(counts.len())?;
    for (&field, &value) in counts {
        let value = u64::try_from(value)
            .map_err(|_| corrupt("Iceberg staged artifact column statistic is negative"))?;
        result.insert(field, value);
    }
    Ok(result)
}

/// Whether a field id is one of the row-lineage columns Iceberg reserves.
///
/// These IDs live outside the table schema. The frozen writer projection adds
/// their reserved definitions so lineage can ride beside ordinary data columns.
const fn is_reserved_row_lineage_field(field_id: i32) -> bool {
    field_id == crate::row_lineage_synth::ICEBERG_RESERVED_FIELD_ID_ROW_ID
        || field_id
            == crate::row_lineage_synth::ICEBERG_RESERVED_FIELD_ID_LAST_UPDATED_SEQUENCE_NUMBER
}

fn projected_bounds(bounds: &BTreeMap<i32, Vec<u8>>) -> impl Iterator<Item = (&i32, &Vec<u8>)> {
    // The reserved physical lineage fields are absent from the table schema
    // and never participate in pruning.
    bounds
        .iter()
        .filter(|(field_id, _)| !is_reserved_row_lineage_field(**field_id))
}

fn bound_type(
    schema: &crate::iceberg::spec::Schema,
    field_id: i32,
) -> Result<&crate::iceberg::spec::PrimitiveType, ConnectorError> {
    let field = schema.field_by_id(field_id).ok_or_else(|| {
        corrupt(format!(
            "Iceberg staged artifact bound names unknown field id {field_id}"
        ))
    })?;
    if matches!(
        field.field_type.as_ref(),
        crate::iceberg::spec::Type::Variant(_)
    ) {
        return Err(corrupt(format!(
            "Iceberg Variant statistics for field id {field_id} are unsupported because Variant writes are unsupported"
        )));
    }
    field.field_type.as_primitive_type().ok_or_else(|| {
        corrupt(format!(
            "Iceberg staged artifact bound field id {field_id} is not a primitive"
        ))
    })
}

fn decode_bounds(
    bounds: &BTreeMap<i32, Vec<u8>>,
    metadata: &TableMetadata,
) -> Result<std::collections::HashMap<i32, crate::iceberg::spec::Datum>, ConnectorError> {
    let schema = metadata.current_schema();
    let mut result = fresh_projection_map(projected_bounds(bounds).count())?;
    for (&field_id, raw) in projected_bounds(bounds) {
        let primitive = bound_type(schema, field_id)?;
        let datum = crate::iceberg::spec::Datum::try_from_bytes(raw, primitive.clone()).map_err(
            |error| {
                corrupt(format!(
                    "decode Iceberg staged artifact bound for field id {field_id}: {error}"
                ))
            },
        )?;
        result.insert(field_id, datum);
    }
    Ok(result)
}

impl IcebergWriteSessionControl {
    /// Publish the inventory moved by this session's sole finish claim.
    async fn commit_received_set_async(
        &self,
        handle: &IcebergWriteCommitSession,
        received: &mut IcebergReceiving,
        request: &ConnectorWriteFinishRequestRef<'_>,
        statistics: Vec<novarocks_connector_api::connector::StatisticsArtifactDraft>,
        document_publication: Option<&novarocks_connector_api::connector::KeyedPublicationIntent>,
        needed_ready: Option<
            &novarocks_connector_api::connector::write_stack::ConnectorWriteNeededReadyReceiving,
        >,
    ) -> Result<
        novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion,
        ConnectorError,
    > {
        let context = request.context;
        #[cfg(novarocks_dev_controls)]
        let phase_started = std::time::Instant::now();
        #[cfg(novarocks_dev_controls)]
        let session_id = handle.session_id();
        #[cfg(novarocks_dev_controls)]
        emit_iceberg_write_phase_marker(
            self.observation_slot.as_ref(),
            context,
            session_id,
            0,
            "publication_enter",
            phase_started,
        );
        validate_context(context)?;
        if received.is_empty() && handle.flavor().is_artifact_row_delta() && request.row_count != 0
        {
            return Err(corrupt("nonzero logical row delta produced no artifact"));
        }

        #[cfg(novarocks_dev_controls)]
        emit_iceberg_write_phase_marker(
            self.observation_slot.as_ref(),
            context,
            session_id,
            0,
            "publication_admission_enter",
            phase_started,
        );
        #[cfg(novarocks_dev_controls)]
        emit_iceberg_write_phase_marker(
            self.observation_slot.as_ref(),
            context,
            session_id,
            0,
            "publication_admission_exit",
            phase_started,
        );
        #[cfg(novarocks_dev_controls)]
        emit_iceberg_write_phase_marker(
            self.observation_slot.as_ref(),
            context,
            session_id,
            0,
            "publication_dispatch_enter",
            phase_started,
        );
        let prepared =
            self.prepare_compact_operation(handle, received, document_publication, context)?;
        // The retained operation now owns the objects and their frozen recipe.
        drop(std::mem::take(received));
        let publication::WritePublicationSend {
            mut outcome,
            cleanup: deferred_cleanup,
        } = self
            .send_operation_async(
                handle,
                prepared,
                statistics,
                document_publication.is_some(),
                context,
            )
            .await;
        if document_publication.is_some()
            && let publication::WritePublicationVerdict::KnownUncommitted {
                failure: rejection, ..
            } = &mut outcome
            && rejection.kind() == ConnectorMutationFailureKind::InvalidRequest
        {
            let error = crate::document_storage::keyed::write::refusal_with_retained_bytes_async(
                &self.runtime,
                handle.table().namespace(),
                handle.table().table_name(),
                context,
                invalid(rejection.message()),
            )
            .await;
            *rejection = failure(
                ConnectorMutationFailureKind::InvalidRequest,
                error.to_string(),
            );
        }
        #[cfg(novarocks_dev_controls)]
        emit_iceberg_write_phase_marker(
            self.observation_slot.as_ref(),
            context,
            session_id,
            0,
            "publication_dispatch_exit",
            phase_started,
        );
        let mut outcome = outcome.into_completion();
        use novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion as Completion;
        let terminal = match &outcome {
            Completion::KnownCommitted { needed, cleanup } => {
                handle.retain_finalization(needed.finalization().clone());
                if let novarocks_connector_api::connector::write_stack::ConnectorWriteCleanupState::Observed(
                    actual,
                ) = cleanup
                {
                    handle.retain_cleanup(actual.clone());
                }
                IcebergWriteSessionState::KnownCommitted {
                    needed: Arc::clone(needed),
                }
            }
            Completion::KnownUncommitted { failure, cleanup } => {
                handle.retain_finalization(cleanup.clone());
                IcebergWriteSessionState::KnownUncommitted {
                    message: failure.message().to_string(),
                }
            }
            Completion::CommitUnknown { failure, .. } => IcebergWriteSessionState::CommitUnknown {
                message: failure.message().to_string(),
                staging_dir: handle.staging_dir(),
            },
        };
        if let Err(error) = handle.settle(terminal) {
            // Local state recording cannot erase an already proven publication verdict.
            if let Completion::KnownCommitted { needed, .. } = &mut outcome {
                // settle failed before storing its alias; no observer received this fact.
                let original =
                    Arc::get_mut(needed).expect("failed settle retains no session alias");
                let finalization =
                    add_finalization_failure(original.finalization().clone(), error.message());
                *original.finalization_mut() = finalization.clone();
                handle.retain_finalization(finalization);
            } else if let Completion::KnownUncommitted { cleanup, .. } = &mut outcome {
                *cleanup = add_finalization_failure(cleanup.clone(), error.message());
                handle.retain_finalization(cleanup.clone());
            }
        }
        #[cfg(novarocks_dev_controls)]
        emit_iceberg_write_phase_marker(
            self.observation_slot.as_ref(),
            context,
            session_id,
            0,
            "publication_settle_exit",
            phase_started,
        );
        if let Completion::KnownCommitted { needed, .. } = &outcome
            && let Some(receiving) = needed_ready
        {
            receiving.publish(Arc::clone(needed))?;
            if deferred_cleanup.is_some() {
                receiving.cleanup_permitted().await;
                #[cfg(novarocks_dev_controls)]
                if let Some(hold) = context.test_request_scope_extension::<novarocks_dev_controls::statement_work::StatementWorkHold>() {
                    hold.wait(novarocks_dev_controls::HOLD_COMMITTED_CLEANUP).await.map_err(invalid)?;
                }
            }
        }
        let mut outcome = Ok(outcome);
        if let Some((operation, journal)) = deferred_cleanup {
            self.complete_committed_cleanup(handle, &operation, &journal, context, &mut outcome)
                .await;
        }
        outcome
    }

    async fn complete_committed_cleanup(
        &self,
        handle: &IcebergWriteCommitSession,
        operation: &crate::commit::operation::IcebergCommitOperation,
        journal: &crate::commit::attempt::observation::PublicationJournal<ConnectorWriteReceipt>,
        context: &ConnectorRequestContext,
        outcome: &mut Result<
            novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion,
            ConnectorError,
        >,
    ) {
        #[cfg(novarocks_dev_controls)]
        if let Some(slot) = &self.observation_slot {
            slot.operation_identity("publication_cleanup", context);
        }
        if let Err(error) = journal
            .settle_committed_cleanup_in(operation, context)
            .await
        {
            if let Some(entry) = journal.current_entry() {
                journal.record_entry_cleanup(
                    entry,
                    ExternalMutationFinalization::Failed(ConnectorMutationFailure::from_connector(
                        error,
                    )),
                );
            } else if let Ok(novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::KnownCommitted { cleanup, .. }) = outcome {
                // The original cleanup author actually failed before it could
                // record a journal report. Preserve that failure, not Complete.
                *cleanup = novarocks_connector_api::connector::write_stack::ConnectorWriteCleanupState::Observed(ExternalMutationFinalization::Failed(ConnectorMutationFailure::from_connector(error)));
            }
        }
        if let Some(entry) = journal.current_entry()
            && let Some(actual) = journal.observed_entry_cleanup(entry)
        {
            if let Ok(novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::KnownCommitted { cleanup, .. }) = outcome {
                    *cleanup = novarocks_connector_api::connector::write_stack::ConnectorWriteCleanupState::Observed(actual.clone());
                }
            handle.retain_cleanup(actual);
        }
    }

    /// Seal a staged write into the receipt its publication will consume.
    ///
    /// The validation above the seal is the *same* validation the committing
    /// path runs, and deliberately so: a staged artifact that would have been
    /// rejected before a snapshot must be rejected before a publication too,
    /// or the create would carry files the ordinary path would never have
    /// admitted.
    ///
    /// What differs is everything after it. Nothing here touches the catalog,
    /// writes a manifest, or creates a snapshot; the validated artifacts are
    /// retained by the receipt's process-local attachment and the session settles as sealed. The
    /// single `NotExist` assert-create that makes them visible stays with the
    /// staged-create capability that owns the target.
    ///
    /// An empty prepared write set reaches this the same way a non-empty one
    /// does. Whether an empty staged create publishes an empty table or refuses
    /// is a decision for the publication, which can see the target; it must not
    /// be inferred here from "there were no fragments".
    fn seal_staged_received_set(
        &self,
        handle: &IcebergWriteCommitSession,
        received: &mut IcebergReceiving,
        statistics: Vec<novarocks_connector_api::connector::StatisticsArtifactDraft>,
        request: &ConnectorWriteFinishRequestRef<'_>,
    ) -> Result<ExternalMutationOutcome<ConnectorWriteReceipt>, ConnectorError> {
        validate_context(request.context)?;
        let metadata = handle.staged_metadata().ok_or_else(|| {
            internal("Iceberg staged write session lost its frozen target metadata")
        })?;
        let receipt = crate::write_codec::seal_compact_staged_files(
            received,
            statistics,
            metadata,
            handle.session_id().to_bytes(),
            request.row_count,
            super::codec::CompactFragmentCodec::for_adapter(&self.adapter),
            self.binding_key(),
        )?;
        handle.settle(IcebergWriteSessionState::Sealed)?;
        Ok(ExternalMutationOutcome::KnownCommitted {
            cleanup: novarocks_connector_api::connector::ExternalMutationFinalization::Complete,
            effect: ExternalMutationEffect::NoOp,
            receipt,
            finalization: ExternalMutationFinalization::Complete,
        })
    }

    /// Project the committed snapshot's row count onto a publication's receipt.
    ///
    /// Only a managed publication claims one: its caller records the published
    /// row count as part of the refresh, and no ordinary DML receipt carries a
    /// row count at all. Returning `None` for everything else is the honest
    /// answer, not a missing feature.
    ///
    /// The read has to reload, and the reload has to reach the catalog.
    /// The frozen publication runner loaded the table before the commit, and every cache
    /// between here and the catalog -- the attempt's request scope included --
    /// still holds that pre-commit view, which by construction cannot know the
    /// snapshot just created. Declaring the external effect is what makes the
    /// observation fresh; it is not implied by dropping the lease sink, which
    /// only stops the reload admitting a vended-credential response after the
    /// attempt froze.
    #[cfg(test)]
    pub(crate) fn publication_row_count(
        &self,
        handle: &IcebergWriteCommitSession,
        snapshot_id: i64,
        context: &ConnectorRequestContext,
    ) -> Result<Option<u64>, ConnectorError> {
        // Transitional P05 bridge for the explicitly unconverted families.
        // INSERT calls the async author directly and never enters this bridge.
        self.runtime
            .resources()
            .catalog_runtime()
            .block_on(self.publication_row_count_async(handle, snapshot_id, context))
            .map_err(|error| unavailable(error.to_string()))?
    }

    pub(crate) async fn publication_row_count_async(
        &self,
        handle: &IcebergWriteCommitSession,
        snapshot_id: i64,
        context: &ConnectorRequestContext,
    ) -> Result<Option<u64>, ConnectorError> {
        #[cfg(novarocks_dev_controls)]
        if let Some(slot) = &self.observation_slot {
            slot.operation_identity("publication_finalization", context);
        }
        if handle.document_publication().is_none() {
            return Ok(None);
        }
        let facts = handle.table();
        self.runtime
            .control_state()
            .invalidate_table_cache(facts.namespace(), facts.table_name());
        let table = self
            .runtime
            .observe_table_classified_for_request_with_snapshots_async(
                facts.namespace(),
                facts.table_name(),
                &context
                    .clone()
                    .without_vended_credential_lease_sink()
                    .after_external_effect(),
                crate::catalog::SnapshotLoading::Refs,
            )
            .await
            .map_err(|(_, message)| message)
            .map_err(|error| internal(error.to_string()))?
            .into_table();
        publication_row_count_from_metadata(handle, table.metadata(), snapshot_id)
    }

    fn decode_evidence(
        &self,
        handle: &IcebergWriteCommitSession,
        evidence: &ExternalMutationEvidence,
    ) -> Result<IcebergWriteSessionEvidenceV5, ConnectorError> {
        if evidence.schema_version() != ICEBERG_WRITE_SESSION_EVIDENCE_VERSION
            || evidence.descriptor() != &self.descriptor
            || evidence.incarnation() != self.key.incarnation
            || evidence.operation_kind() != ICEBERG_WRITE_SESSION_OPERATION_KIND
        {
            return Err(invalid(
                "Iceberg write session evidence does not belong to this exact generation",
            ));
        }
        if evidence.operation_id().to_bytes() != handle.session_id().to_bytes() {
            return Err(invalid(
                "Iceberg write session evidence names a different write session",
            ));
        }
        let payload: IcebergWriteSessionEvidenceV5 =
            serde_json::from_slice(evidence.provider_payload().as_ref())
                .map_err(|error| corrupt(error.to_string()))?;
        payload.validate(&self.descriptor, self.key.incarnation, handle)?;
        if handle.recovery_evidence()? != *evidence {
            return Err(corrupt(
                "Iceberg recovery evidence differs from the exact checked send carrier",
            ));
        }
        Ok(payload)
    }

    /// Close the active receiver, or project an already-owned terminal result.
    fn release_session(
        &self,
        handle: &IcebergWriteCommitSession,
        production: ConnectorWriteAbortProduction,
    ) -> Result<(ConnectorWriteAbortOutcome, Option<IcebergReceiving>), ConnectorError> {
        let (observed, received) = handle.claim_release_state(production)?;
        let outcome = project_released_state(handle, observed)?;
        Ok((outcome, received))
    }

    async fn reject_before_commit(
        &self,
        handle: &IcebergWriteCommitSession,
        error: ConnectorError,
        production: ConnectorWriteAbortProduction,
        received: IcebergReceiving,
        context: &ConnectorRequestContext,
    ) -> Result<ExternalMutationOutcome<ConnectorWriteReceipt>, ConnectorError> {
        // This call owns the only finish claim. Existing post-send and
        // sealed-terminal errors retain their original outcome.
        if !matches!(handle.state(), Ok(IcebergWriteSessionState::Committing)) {
            return Err(error);
        }
        handle.reject_claimed_finish(&error)?;
        let cleanup = if production == ConnectorWriteAbortProduction::CompleteReceived {
            self.cleanup_received_or_failure(handle, received, context)
                .await
        } else {
            handle.terminal_finalization()
        };
        Ok(ExternalMutationOutcome::KnownUncommitted {
            failure: ConnectorMutationFailure::from_connector(error),
            cleanup,
        })
    }

    async fn cleanup_received_or_failure(
        &self,
        handle: &IcebergWriteCommitSession,
        received: IcebergReceiving,
        context: &ConnectorRequestContext,
    ) -> ExternalMutationFinalization {
        match self
            .cleanup_received_set_async(handle, received, context)
            .await
        {
            Ok(cleanup) => cleanup,
            Err(cause) => {
                let cleanup = ExternalMutationFinalization::Failed(
                    ConnectorMutationFailure::from_connector(cause),
                );
                handle.retain_cleanup(cleanup.clone());
                handle.retain_finalization(cleanup.clone());
                cleanup
            }
        }
    }
}

fn publication_row_count_from_metadata(
    handle: &IcebergWriteCommitSession,
    metadata: &TableMetadata,
    snapshot_id: i64,
) -> Result<Option<u64>, ConnectorError> {
    if handle.document_publication().is_none() {
        return Ok(None);
    }
    let snapshot = metadata.snapshot_by_id(snapshot_id).ok_or_else(|| {
        internal("committed Iceberg snapshot is absent during managed row-count projection")
    })?;
    if let Some(records) = handle.document_records()? {
        validate_document_records(snapshot, &records)?;
    }
    publication_row_count(snapshot)
}

fn publication_row_count(
    snapshot: &crate::iceberg::spec::Snapshot,
) -> Result<Option<u64>, ConnectorError> {
    snapshot
        .summary()
        .additional_properties
        .get("total-records")
        .map(|value| value.parse::<u64>())
        .transpose()
        .map_err(|error| {
            corrupt(format!(
                "committed Iceberg snapshot has an unreadable row count: {error}"
            ))
        })
}

fn validate_document_records(
    snapshot: &crate::iceberg::spec::Snapshot,
    records: &BTreeMap<String, String>,
) -> Result<(), ConnectorError> {
    for (key, value) in records {
        if snapshot.summary().additional_properties.get(key) != Some(value) {
            return Err(corrupt(format!(
                "selected publication snapshot {} has mismatching record {key}",
                snapshot.snapshot_id()
            )));
        }
    }
    Ok(())
}

/// Terminate a session whose empty prepared write set means "do nothing".
///
/// The session flavor and the caller's declared publication disposition
/// decide whether an empty write can settle without publication.
///
/// Nothing external is touched here: no snapshot is created, the target ref
/// keeps the head the session froze, and the outcome names the version the
/// target already held so a caller records an unchanged result rather than a
/// failure. It needs no catalog at all, because every fact it uses was frozen
/// at `begin_write`.
///
/// A target with no snapshot remains without one. Its NoOp receipt identifies
/// the exact frozen table/ref facts and reports no invented snapshot number.
pub(super) fn empty_write_needed(
    handle: &IcebergWriteCommitSession,
) -> Result<Arc<ConnectorWriteNeededReady>, ConnectorError> {
    let receipt = match handle.table().base_snapshot_id() {
        // Keep existing snapshot-bearing V1 receipt bytes exactly unchanged.
        Some(snapshot) => {
            crate::write_codec::connector_write_receipt_with_partitioning(snapshot, None, None)
        }
        None => crate::write_codec::connector_unchanged_snapshotless_write_receipt(
            handle.table(),
            handle.base_version_digest(),
        ),
    }
    .map_err(invalid)?;
    Ok(Arc::new(ConnectorWriteNeededReady::new(
        ExternalMutationEffect::NoOp,
        receipt,
        ExternalMutationFinalization::Complete,
    )))
}

#[cfg(test)]
pub(crate) fn release_session_state(
    _descriptor: &ConnectorInstanceDescriptor,
    _incarnation: ProviderBindingEpoch,
    handle: &IcebergWriteCommitSession,
) -> Result<ConnectorWriteAbortOutcome, ConnectorError> {
    let (observed, _) = handle.claim_release_state(ConnectorWriteAbortProduction::Unproven)?;
    project_released_state(handle, observed)
}

fn project_released_state(
    handle: &IcebergWriteCommitSession,
    observed: IcebergWriteSessionState,
) -> Result<ConnectorWriteAbortOutcome, ConnectorError> {
    match observed {
        IcebergWriteSessionState::Committing => Err(unavailable(
            "Iceberg write abort cannot race an in-progress external commit",
        )),
        IcebergWriteSessionState::Active | IcebergWriteSessionState::KnownUncommitted { .. } => {
            Ok(ConnectorWriteAbortOutcome::KnownUncommitted {
                cleanup: handle.terminal_finalization(),
            })
        }
        // A sealed staged write never reached the catalog, so releasing it
        // is proven-uncommitted. The staged objects it wrote belong to the
        // staged target, and the publication that owns that target is what
        // deletes them; this session has no authority over them at all.
        IcebergWriteSessionState::Sealed => Ok(ConnectorWriteAbortOutcome::KnownUncommitted {
            cleanup: ExternalMutationFinalization::Complete,
        }),
        IcebergWriteSessionState::KnownCommitted { needed } => {
            // Abort borrows the original exact fact; it cannot undo or reproject it.
            Ok(ConnectorWriteAbortOutcome::KnownCommitted {
                needed,
                cleanup: handle.terminal_cleanup(),
            })
        }
        IcebergWriteSessionState::CommitUnknown {
            message,
            staging_dir,
        } => {
            // Abort cannot resolve ambiguity, and the staged objects stay
            // where reconciliation can still find them.
            let failure = failure(
                ConnectorMutationFailureKind::Unavailable,
                format!("{message}; staged files remain at {staging_dir}"),
            );
            Ok(ConnectorWriteAbortOutcome::CommitUnknown {
                failure: if handle.commit_protocol().operation().style()
                    == crate::commit::model::CommitStyle::Transaction
                {
                    crate::commit::conflict::commit_state_unknown(
                        handle.commit_protocol().operation(),
                        failure,
                    )
                } else {
                    failure
                },
                evidence: handle.recovery_evidence()?,
            })
        }
    }
}

impl IcebergWriteSessionControl {
    /// Resolve a session whose external outcome is unknown, by read-only
    /// adjudication against the durable snapshot marker.
    ///
    /// Marker absence is *not* proof of non-commit: the session stays unknown
    /// and every staged object is left untouched.
    pub fn adjudicate_session(
        &self,
        handle: &IcebergWriteCommitSession,
        evidence: &ExternalMutationEvidence,
        context: &ConnectorRequestContext,
    ) -> Result<ExternalMutationOutcome<ConnectorWriteReceipt>, ConnectorError> {
        // Transitional P05 bridge for the explicitly unconverted families.
        // INSERT calls the async author directly and never enters this bridge.
        self.runtime
            .resources()
            .catalog_runtime()
            .block_on(self.adjudicate_session_async(handle, evidence, context))
            .map_err(|error| unavailable(error.to_string()))?
    }

    pub async fn adjudicate_session_async(
        &self,
        handle: &IcebergWriteCommitSession,
        evidence: &ExternalMutationEvidence,
        context: &ConnectorRequestContext,
    ) -> Result<ExternalMutationOutcome<ConnectorWriteReceipt>, ConnectorError> {
        let mut outcome = self
            .adjudicate_session_inner_async(handle, evidence, context)
            .await?;
        if let ExternalMutationOutcome::CommitUnknown { failure, .. } = &mut outcome
            && handle.commit_protocol().operation().style() == CommitStyle::Transaction
        {
            *failure = crate::commit::conflict::commit_state_unknown(
                handle.commit_protocol().operation(),
                failure.clone(),
            );
        }
        retain_reconciled_committed_fact(handle, &mut outcome);
        Ok(outcome)
    }

    async fn adjudicate_session_inner_async(
        &self,
        handle: &IcebergWriteCommitSession,
        evidence: &ExternalMutationEvidence,
        context: &ConnectorRequestContext,
    ) -> Result<ExternalMutationOutcome<ConnectorWriteReceipt>, ConnectorError> {
        use crate::commit::attempt::observation::PublicationJournal;
        use crate::commit::publication_descriptor::{
            AttributionPlan, PositiveAttributionObservation,
        };
        use novarocks_connector_api::connector::{CommitConclusion, KeyedWriteObservation};
        validate_context(context)?;
        let decoded = self.decode_evidence(handle, evidence)?;
        match handle.state()? {
            IcebergWriteSessionState::Active | IcebergWriteSessionState::Sealed => {
                return Err(invalid(
                    "Iceberg write reconciliation requires a prior external publication",
                ));
            }
            IcebergWriteSessionState::Committing => {
                return Err(unavailable(
                    "Iceberg write reconciliation cannot race an in-progress external commit",
                ));
            }
            _ => {}
        }
        let retained = handle.recovery_evidence()?;
        let owner = PublicationJournal::<ConnectorWriteReceipt>::from_evidence(evidence)?.or(
            PublicationJournal::<ConnectorWriteReceipt>::from_evidence(&retained)?,
        );
        let Some((journal, entry)) = owner else {
            return Ok(ExternalMutationOutcome::CommitUnknown {
                failure: failure(
                    ConnectorMutationFailureKind::Unavailable,
                    "Read-only write reconciliation has no original in-process publication journal",
                ),
                evidence: evidence.clone(),
            });
        };
        let original = journal.catalog_entry_outcome(entry);
        let known = match &original {
            ExternalMutationOutcome::KnownUncommitted { .. } => return Ok(original),
            ExternalMutationOutcome::KnownCommitted { .. }
                if handle.document_publication().is_none() =>
            {
                return Ok(original);
            }
            ExternalMutationOutcome::KnownCommitted { .. } => true,
            ExternalMutationOutcome::CommitUnknown { .. } => false,
        };
        let known_snapshot = match journal.commit_outcome(entry) {
            crate::catalog::error::CatalogOutcome::KnownCommitted { receipt, .. } => {
                receipt.snapshot_id
            }
            _ => None,
        };
        if known && known_snapshot.is_none() {
            return Ok(journal.catalog_entry_outcome(entry));
        }
        let failed_observation =
            |error| failed_write_observation(handle.commit_protocol().operation(), original, error);
        let descriptor = journal
            .entry_descriptor(entry)
            .ok_or_else(|| invalid("Write journal entry is unavailable"))?;
        let keyed_send = if let Some(selection) = decoded.keyed_selection.as_ref()
            && !known
        {
            if !matches!(&descriptor.attribution, AttributionPlan::KeyedSnapshot(original)
                if original == selection)
            {
                return failed_observation(corrupt(
                    "keyed recovery selection differs from the original journal",
                ));
            }
            let Some(publication) = handle.document_publication() else {
                return failed_observation(corrupt(
                    "keyed recovery has no original write declaration",
                ));
            };
            let frames = handle
                .document_records()?
                .ok_or_else(|| corrupt("keyed recovery lost the original record frames"))?;
            let exact = selection
                .to_evidence(
                    handle.session_id().to_bytes(),
                    publication.declaration().target_object_id().clone(),
                    &frames,
                )
                .map_err(|error| corrupt(error.to_string()))?;
            let publication_id = publication.declaration().publication_id();
            // Retain the original send proof even if the table read fails.
            handle.retain_keyed_observation(KeyedWriteObservation {
                publication_id,
                evidence: exact.clone(),
                conclusion: CommitConclusion::StillUnknown,
                observed_current_snapshot: None,
            });
            Some((publication_id, exact))
        } else {
            None
        };
        // Once a positive verdict exists, reload is optional finalization and
        // consumes the original entry's one finite grant.
        let read_context = if known {
            match receive_existing_finalization_context(
                handle,
                &journal,
                entry,
                context,
                self.runtime.novarocks_catalog().evidence_policy(),
            ) {
                Ok(context) => context,
                Err(error) => {
                    return Ok(reconciled_known_committed_outcome(
                        handle,
                        &journal,
                        entry,
                        known_snapshot.unwrap(),
                        Err(error),
                    ));
                }
            }
        } else {
            context.clone()
        };
        let _finalizing = if known {
            journal.finalization_activity(entry)
        } else {
            None
        };
        let facts = handle.table();
        let read_context = read_context
            .without_vended_credential_lease_sink()
            .after_external_effect();
        let physical = match self
            .runtime
            .load_table_for_request_async(facts.namespace(), facts.table_name(), &read_context)
            .await
        {
            Ok(physical) => physical,
            Err(error) => {
                if let Some(snapshot) = known_snapshot {
                    return Ok(reconciled_known_committed_outcome(
                        handle,
                        &journal,
                        entry,
                        snapshot,
                        Err(internal(format!(
                            "read committed Iceberg write during reconciliation: {error}"
                        ))),
                    ));
                }
                return failed_observation(unavailable(error));
            }
        };
        let table = physical.into_table();
        let metadata = table.metadata();
        if metadata.uuid().to_string() != facts.table_uuid() {
            if let Some(snapshot) = known_snapshot {
                return Ok(reconciled_known_committed_outcome(
                    handle,
                    &journal,
                    entry,
                    snapshot,
                    Err(corrupt(
                        "committed Iceberg write target changed identity before reconciliation finalization",
                    )),
                ));
            }
            return failed_observation(invalid(
                "Iceberg write reconciliation loaded a different table identity",
            ));
        }
        if let Some(snapshot) = known_snapshot {
            return Ok(reconciled_known_committed_outcome(
                handle,
                &journal,
                entry,
                snapshot,
                Ok(metadata),
            ));
        }
        if let Some((publication_id, exact)) = keyed_send {
            let mut current = metadata.current_snapshot_id();
            let mut conclusion = match observe_keyed_send(metadata, &exact) {
                Ok(conclusion) => conclusion,
                Err(error) => return failed_observation(error),
            };
            let mut positive = descriptor.attribution.observe_table_metadata(metadata);
            if conclusion == CommitConclusion::StillUnknown {
                // A freshly visible result can settle this original statement.
                // Both observations use the same exact authority and deadline.
                if let Ok(later) = self
                    .runtime
                    .load_table_for_request_async(
                        facts.namespace(),
                        facts.table_name(),
                        &read_context.clone().after_external_effect(),
                    )
                    .await
                {
                    let later = later.into_table();
                    let later_metadata = later.metadata();
                    if later_metadata.uuid() == metadata.uuid() {
                        if let Ok(next) = observe_keyed_send(later_metadata, &exact) {
                            conclusion = next;
                            current = later_metadata.current_snapshot_id();
                            positive = descriptor
                                .attribution
                                .observe_table_metadata(later_metadata);
                        }
                    } else {
                        conclusion = CommitConclusion::InvalidatedUndetermined;
                        current = None;
                    }
                }
            }
            if matches!(conclusion, CommitConclusion::Committed(_)) {
                let Some(observation) = positive else {
                    return failed_observation(corrupt(
                        "keyed observation did not match the original send probe",
                    ));
                };
                if journal
                    .append_positive_proof_with_finalization(
                        descriptor.key,
                        observation,
                        self.runtime
                            .novarocks_catalog()
                            .positive_attribution_finalization(),
                    )
                    .is_err()
                {
                    return Ok(journal.catalog_entry_outcome(entry));
                }
                let mut outcome = journal.catalog_entry_outcome(entry);
                if let Err(error) = receive_existing_finalization_context(
                    handle,
                    &journal,
                    entry,
                    context,
                    self.runtime.novarocks_catalog().evidence_policy(),
                ) && let ExternalMutationOutcome::KnownCommitted { finalization, .. } =
                    &mut outcome
                {
                    *finalization = add_finalization_failure(finalization.clone(), error.message());
                    journal.record_entry_finalization(entry, finalization.clone());
                }
                handle.retain_keyed_observation(KeyedWriteObservation {
                    publication_id,
                    evidence: exact,
                    conclusion,
                    observed_current_snapshot: current,
                });
                return Ok(outcome);
            }
            handle.retain_keyed_observation(KeyedWriteObservation {
                publication_id,
                evidence: exact,
                conclusion,
                observed_current_snapshot: current,
            });
            return Ok(journal.catalog_entry_outcome(entry));
        }
        let managed_repartition = handle
            .repartition()
            .is_some_and(|value| value.storage_updates().is_some())
            || handle
                .document_publication()
                .is_some_and(|facts| facts.declaration().slot_update().is_some());
        let (snapshot_id, observation) = if managed_repartition {
            let AttributionPlan::ManagedRepartition {
                snapshot_id,
                session,
                ..
            } = &descriptor.attribution
            else {
                return Ok(journal.catalog_entry_outcome(entry));
            };
            if !decoded.names_publication(*snapshot_id, handle.table().base_snapshot_id())
                || session != &handle.session_id().to_string()
            {
                return Ok(journal.catalog_entry_outcome(entry));
            }
            let Some(observation) = descriptor.attribution.observe_table_metadata(metadata) else {
                return Ok(journal.catalog_entry_outcome(entry));
            };
            if !descriptor.attribution.matches_observation(&observation) {
                return Ok(journal.catalog_entry_outcome(entry));
            }
            (*snapshot_id, observation)
        } else {
            let expected = handle.session_id().to_string();
            let mut matched = None;
            for snapshot in metadata.snapshots() {
                let marker = snapshot
                    .summary()
                    .additional_properties
                    .get(ICEBERG_WRITE_SESSION_MARKER_PROPERTY);
                if marker.is_some_and(|value| *value == expected)
                    && matched
                        .replace((snapshot.snapshot_id(), marker.unwrap().clone()))
                        .is_some()
                {
                    return failed_observation(corrupt(
                        "Iceberg write session marker matches multiple snapshots",
                    ));
                }
            }
            let Some((snapshot_id, marker_value)) = matched else {
                return Ok(journal.catalog_entry_outcome(entry));
            };
            (
                snapshot_id,
                PositiveAttributionObservation::SnapshotMarker {
                    table_uuid: metadata.uuid(),
                    snapshot_id,
                    marker_key: ICEBERG_WRITE_SESSION_MARKER_PROPERTY.to_owned(),
                    marker_value,
                },
            )
        };
        if decoded.document_record_digest.is_some() {
            let records = handle
                .document_records()?
                .ok_or_else(|| corrupt("keyed publication evidence lost its exact record bytes"))?;
            let validated = validate_document_records(
                metadata
                    .snapshot_by_id(snapshot_id)
                    .ok_or_else(|| corrupt("selected publication snapshot is absent"))?,
                &records,
            );
            if managed_repartition && validated.is_err() {
                return Ok(journal.catalog_entry_outcome(entry));
            }
            validated?;
        }
        if journal
            .append_positive_proof_with_finalization(
                descriptor.key,
                observation,
                self.runtime
                    .novarocks_catalog()
                    .positive_attribution_finalization(),
            )
            .is_err()
        {
            return Ok(journal.catalog_entry_outcome(entry));
        }
        let projection = receive_existing_finalization_context(
            handle,
            &journal,
            entry,
            context,
            self.runtime.novarocks_catalog().evidence_policy(),
        );
        let _finalizing = projection
            .as_ref()
            .ok()
            .and_then(|_| journal.finalization_activity(entry));
        Ok(reconciled_known_committed_outcome(
            handle,
            &journal,
            entry,
            snapshot_id,
            projection.map(|_| metadata),
        ))
    }
}

fn observe_keyed_send(
    metadata: &TableMetadata,
    evidence: &novarocks_connector_api::connector::UnknownCommitEvidence,
) -> Result<novarocks_connector_api::connector::CommitConclusion, ConnectorError> {
    use crate::document_storage::keyed::{resolution, view::project_snapshot};
    use novarocks_connector_api::connector::UnknownCommitIdentity;
    let UnknownCommitIdentity::SnapshotSend(send) = &evidence.identity else {
        return Err(internal(
            "keyed snapshot selection did not produce grouped evidence",
        ));
    };
    let current = metadata.current_snapshot_id();
    let snapshots = metadata
        .snapshots()
        .map(|snapshot| {
            project_snapshot(snapshot, Some(snapshot.snapshot_id()) == current)
                .map_err(crate::document_storage::observation::keyed_read_error)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let snapshots = resolution::index_snapshots(&snapshots)?;
    resolution::resolve_snapshot_send(current, &snapshots, evidence, send)
}

fn failed_write_observation<R>(
    operation: CommitOperation,
    original: ExternalMutationOutcome<R>,
    error: ConnectorError,
) -> Result<ExternalMutationOutcome<R>, ConnectorError> {
    use crate::commit::commit_failure::{CommitFailureKind, commit_failure};

    match original {
        // A failed or ambiguous observation cannot settle the checked send.
        // Keep its exact evidence and use the observation as public detail.
        ExternalMutationOutcome::CommitUnknown { failure, evidence }
            if operation.style() == CommitStyle::Transaction =>
        {
            Ok(ExternalMutationOutcome::CommitUnknown {
                failure: commit_failure(
                    operation,
                    CommitFailureKind::Unknown,
                    failure,
                    &error.to_string(),
                ),
                evidence,
            })
        }
        _ => Err(error),
    }
}

fn receive_existing_finalization_context(
    handle: &IcebergWriteCommitSession,
    journal: &crate::commit::attempt::observation::PublicationJournal<ConnectorWriteReceipt>,
    entry: crate::commit::attempt::observation::JournalEntryRef,
    original: &ConnectorRequestContext,
    policy: crate::catalog::publication::CatalogEvidencePolicy,
) -> Result<ConnectorRequestContext, ConnectorError> {
    // This is the original positive-entry author, not the public getter.
    // Rechecking its cached finite grant never restarts the deadline.
    let grant = journal.finalization_context(entry, policy)?;
    if let Some(context) = handle.finalization_context_for_entry(entry)? {
        if context.deadline() != grant.deadline() {
            return Err(invalid(
                "Iceberg finalization context and original finite grant differ",
            ));
        }
        validate_context(&context)?;
        return Ok(context);
    }
    let context = grant.for_io(original)?;
    handle.receive_finalization_context(entry, context)
}

fn retained_committed_completion(
    handle: &IcebergWriteCommitSession,
    outcome: ExternalMutationOutcome<ConnectorWriteReceipt>,
) -> novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion {
    use novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion;
    match outcome {
        ExternalMutationOutcome::KnownCommitted {
            effect,
            receipt,
            finalization,
            cleanup: _,
        } => {
            if let Ok(IcebergWriteSessionState::KnownCommitted { needed }) = handle.state()
                && needed.effect() == effect
                && needed.receipt() == &receipt
                && needed.finalization() == &finalization
            {
                return ConnectorWritePublicationCompletion::KnownCommitted {
                    needed,
                    cleanup: handle.terminal_cleanup(),
                };
            }
            // A failed local state lock cannot erase the actual journal verdict.
            ConnectorWritePublicationCompletion::KnownCommitted {
                needed: Arc::new(
                    novarocks_connector_api::connector::write_stack::ConnectorWriteNeededReady::new(
                        effect,
                        receipt,
                        finalization,
                    ),
                ),
                cleanup: handle.terminal_cleanup(),
            }
        }
        ExternalMutationOutcome::CommitUnknown { failure, evidence } => {
            ConnectorWritePublicationCompletion::CommitUnknown {
                failure,
                evidence,
                keyed_observation: handle.keyed_observation(),
            }
        }
        other => ConnectorWritePublicationCompletion::from_outcome(other),
    }
}

fn retain_reconciled_committed_fact(
    handle: &IcebergWriteCommitSession,
    outcome: &mut ExternalMutationOutcome<ConnectorWriteReceipt>,
) {
    let ExternalMutationOutcome::KnownCommitted {
        effect,
        receipt,
        finalization,
        cleanup: _,
    } = outcome
    else {
        return;
    };
    // Reuse an unchanged canonical fact; a newly enriched original verdict is sealed once.
    let needed = match handle.state() {
        Ok(IcebergWriteSessionState::KnownCommitted { needed })
            if needed.effect() == *effect
                && needed.receipt() == receipt
                && needed.finalization() == finalization =>
        {
            needed
        }
        _ => {
            let needed =
                novarocks_connector_api::connector::write_stack::ConnectorWriteNeededReady::new(
                    *effect,
                    receipt.clone(),
                    finalization.clone(),
                );
            Arc::new(if let Some(observation) = handle.keyed_observation() {
                needed.with_keyed_observation(observation)
            } else {
                needed
            })
        }
    };
    if let Err(error) = handle.settle(IcebergWriteSessionState::KnownCommitted { needed }) {
        *finalization = add_finalization_failure(finalization.clone(), error.message());
    }
    handle.retain_finalization(finalization.clone());
    if let Ok(Some((_, journal))) = handle.retained_publication()
        && let Some(entry) = journal.current_entry()
        && let Some(actual) = journal.observed_entry_cleanup(entry)
    {
        handle.retain_cleanup(actual);
    }
}

fn reconciled_known_committed_outcome(
    handle: &IcebergWriteCommitSession,
    journal: &crate::commit::attempt::observation::PublicationJournal<ConnectorWriteReceipt>,
    entry: crate::commit::attempt::observation::JournalEntryRef,
    snapshot_id: i64,
    metadata: Result<&TableMetadata, ConnectorError>,
) -> ExternalMutationOutcome<ConnectorWriteReceipt> {
    let ExternalMutationOutcome::KnownCommitted {
        cleanup,
        effect,
        receipt,
        mut finalization,
    } = journal.catalog_entry_outcome(entry)
    else {
        return journal.catalog_entry_outcome(entry);
    };
    let enriched = metadata
        .and_then(|metadata| publication_row_count_from_metadata(handle, metadata, snapshot_id))
        .and_then(|rows| {
            let version = receipt
                .committed_version()
                .cloned()
                .ok_or_else(|| corrupt("Committed write receipt has no frozen version"))?;
            match receipt.committed_partitioning() {
                Some(partitioning) => {
                    ConnectorWriteReceipt::try_new_with_committed_facts_and_partitioning(
                        receipt.payload().clone(),
                        version,
                        rows,
                        partitioning.clone(),
                    )
                }
                None => ConnectorWriteReceipt::try_new_with_committed_facts(
                    receipt.payload().clone(),
                    version,
                    rows,
                ),
            }
        });
    let receipt = match enriched {
        Ok(enriched) => enriched,
        Err(error) => {
            finalization = add_finalization_failure(finalization, error.message());
            receipt
        }
    };
    journal.record_entry_finalization(entry, finalization.clone());
    handle.retain_finalization(finalization.clone());
    if let Some(actual) = journal.observed_entry_cleanup(entry) {
        handle.retain_cleanup(actual);
    }
    ExternalMutationOutcome::KnownCommitted {
        cleanup,
        effect,
        receipt,
        finalization,
    }
}

/// Assemble the neutral session plan from the provider's sealed targets.
///
/// A branch's routing facts travel with it; its writer recipe stays opaque. The
/// two are deliberately separate: the recipe is what a backend executes, and the
/// route facts are what SQL needs to decide which branch a row belongs to.
pub(crate) fn session_plan_from_targets(
    adapter: &IcebergWriteAdapter,
    mut handle: IcebergWriteCommitSession,
    targets: Vec<crate::commit::write_stack::planning::IcebergWriteTargetPlan>,
    statistics_metadata: Option<&TableMetadata>,
    statistics_context: Option<&novarocks_connector_api::connector::ConnectorRequestContext>,
) -> Result<ConnectorWriteSessionPlan, ConnectorError> {
    let statistics_enabled = !handle.flavor().is_distributed_rewrite()
        && statistics_metadata.is_some_and(collect_on_write_enabled);
    // An empty or metadata-only publication launches no statistics writer.
    let writes_rows = handle.document_publication().is_none_or(|publication| {
        publication.technique()
            != novarocks_connector_api::connector::ConnectorManagedPublicationTechnique::MetadataOnly
    });
    let statistics_eligible = matches!(
        handle.commit_op_kind(),
        CommitOpKind::FastAppend | CommitOpKind::FullRefresh
    ) && writes_rows;
    let mut expectations = BTreeMap::new();
    let plans = targets
        .into_iter()
        .map(|target| {
            let (ordinal, writer, input, route, rewrite_group_digest, position_materialization) =
                target.into_parts();
            let statistics = write_statistics_contract(
                &writer,
                &input,
                statistics_metadata,
                statistics_enabled && statistics_eligible,
                statistics_context,
            )?;
            if !statistics.is_empty() {
                expectations.insert(
                    ordinal,
                    statistics
                        .requirements()
                        .iter()
                        .map(|requirement| requirement.artifact().clone())
                        .collect(),
                );
            }
            let plan =
                ConnectorWriteTargetPlan::new(ordinal, adapter.wrap_writer_handle(writer), input)
                    .with_statistics_contract(statistics)?;
            let plan = match route {
                Some(route) => plan.with_route(route),
                None => plan,
            };
            let plan = match position_materialization {
                Some(group) => plan.with_position_materialization(group),
                None => plan,
            };
            let plan = match rewrite_group_digest {
                Some(digest) => plan.with_rewrite_group_digest(digest),
                None => plan,
            };
            Ok(plan)
        })
        .collect::<Result<Vec<_>, ConnectorError>>()?;
    handle = handle.with_statistics_expectations(expectations)?;
    let commit = adapter.wrap_commit_session(handle);
    ConnectorWriteSessionPlan::try_new(commit, plans)
}

fn position_contribution_group(
    session: IcebergWriteSessionId,
    target: &super::planning::IcebergWriteTargetPlan,
) -> Result<(ConnectorMutationContributionGroup, ConnectorWriteInputShape), ConnectorError> {
    use arrow::datatypes::{DataType, Field};
    use novarocks_connector_types::ConnectorMutationContributionGroupId;
    use novarocks_scalar_types::FunctionValueType;

    let route = target
        .route()
        .ok_or_else(|| invalid("Iceberg materialization lost its position route"))?;
    let fields = target.input().fields_iter().collect::<Vec<_>>();
    let [file, pos, spec, partition] = fields.as_slice() else {
        return Err(invalid(
            "Iceberg materialization lost its raw position fields",
        ));
    };
    let raw = ConnectorWriteInputShape::PositionDelete {
        identity_fields: vec![(*file).clone(), (*pos).clone()],
        partition_source_fields: vec![(*spec).clone(), (*partition).clone()],
    };
    let mut hasher = Sha256::new();
    hasher.update(b"novarocks.iceberg.position-contribution.v1\0");
    hasher.update(session.to_bytes());
    hasher.update(target.ordinal().get().to_be_bytes());
    let id = ConnectorMutationContributionGroupId::from_bytes(hasher.finalize().into());
    let routes = if route.accepted_effects().len() == 1 {
        vec![route.clone()]
    } else {
        use novarocks_connector_api::connector::write_stack::session::ConnectorWriteRouteFacts;
        use novarocks_connector_types::ConnectorWriteRouteId;
        route
            .accepted_effects()
            .iter()
            .map(|&effect| {
                let mut hasher = Sha256::new();
                hasher.update(route.route_id().to_bytes());
                hasher.update([effect as u8]);
                ConnectorWriteRouteFacts::try_new(
                    ConnectorWriteRouteId::from_bytes(hasher.finalize().into()),
                    vec![effect],
                    route.input_ordinals().to_vec(),
                    route.requirements().clone(),
                )
            })
            .collect::<Result<Vec<_>, _>>()?
    };
    let group = ConnectorMutationContributionGroup::try_new(id, raw, file.token(), routes)?;
    let shard_fields = [
        ("driver", DataType::Int64),
        ("high32", DataType::Int32),
        ("container", DataType::Int32),
        ("index", DataType::Int64),
        ("count", DataType::Int64),
        ("bitmap", DataType::Binary),
    ]
    .into_iter()
    .map(|(name, data_type)| {
        let mut hasher = Sha256::new();
        hasher.update(id.to_bytes());
        hasher.update(name.as_bytes());
        ConnectorWriteFieldBinding::try_new_typed(
            ConnectorWriteFieldToken::from_bytes(hasher.finalize().into()),
            Field::new(name, data_type.clone(), false),
            FunctionValueType::new(data_type, false),
        )
    })
    .collect::<Result<Vec<_>, _>>()?;
    let writer_input = ConnectorWriteInputShape::DeletionVector {
        identity_fields: vec![(*file).clone(), (*spec).clone(), (*partition).clone()],
        partition_source_fields: shard_fields,
    };
    Ok((group, writer_input))
}

pub(crate) fn collect_on_write_property_enabled(value: &str) -> bool {
    !value.eq_ignore_ascii_case("false")
}

fn collect_on_write_enabled(metadata: &TableMetadata) -> bool {
    metadata
        .properties()
        .get(crate::stats_assembler::COLLECT_ON_WRITE_PROPERTY)
        .is_none_or(|value| collect_on_write_property_enabled(value))
}

fn write_statistics_contract(
    writer: &crate::commit::write_stack::domain::IcebergWriterHandle,
    input: &novarocks_connector_types::ConnectorWriteInputShape,
    metadata: Option<&TableMetadata>,
    enabled: bool,
    context: Option<&novarocks_connector_api::connector::ConnectorRequestContext>,
) -> Result<WriteStatisticsContract, ConnectorError> {
    let Some(data_recipe) = writer.data() else {
        return WriteStatisticsContract::try_new(input, Vec::new());
    };
    if let Some(metadata) = metadata {
        let declarations = crate::scalar_integer_domain::of_schema(
            metadata.current_schema(),
            &crate::scalar_integer_domain::metadata_declarations(metadata)?,
        )?;
        for binding in input.fields() {
            let field = binding.field();
            if let Some(storage) = metadata
                .current_schema()
                .field_by_name_case_insensitive(field.name())
                && let Some(domain) = declarations.get(&storage.id)
                && field.data_type() != &domain.data_type()
            {
                return Err(invalid(
                    "Iceberg write input differs from the authoritative scalar integer declaration",
                ));
            }
        }
    }
    if !enabled {
        return WriteStatisticsContract::try_new(input, Vec::new());
    }
    let metadata = metadata
        .ok_or_else(|| invalid("Iceberg collect-on-write requires authoritative table metadata"))?;
    let context = context
        .ok_or_else(|| invalid("Iceberg statistics lost its original preparation context"))?;
    let declarations = crate::metadata::with_pure_schema_creation(context, |creation| {
        crate::commit::write_shared::canonical_data_write_fields(metadata, creation)
    })?;
    let iceberg_schema = metadata.current_schema();
    // The complete writer input is independent of storage. Field IDs and
    // storage compatibility continue to come from the same frozen declaration.
    let mut requirements = Vec::new();
    for (ordinal, binding) in input.fields().into_iter().enumerate() {
        let field = binding.field();
        let authoritative = declarations.iter().find(|declaration| {
            declaration
                .field()
                .name()
                .eq_ignore_ascii_case(field.name())
        });
        if authoritative.is_none()
            && data_recipe.row_lineage()
            && matches!(
                field.name().as_str(),
                crate::row_lineage_synth::ICEBERG_ROW_ID_COL
                    | crate::row_lineage_synth::ICEBERG_LAST_UPDATED_SEQ_COL
            )
        {
            continue;
        }
        let authoritative = authoritative.ok_or_else(|| {
            invalid("Iceberg statistics lost its complete authoritative writer declaration")
        })?;
        let Some((field_id, value_type)) = resolve_statistics_field_with_declaration(
            iceberg_schema,
            field,
            data_recipe.row_lineage(),
            binding.execution_type().ok_or_else(|| {
                invalid("Iceberg statistics writer input has no complete declaration")
            })?,
            binding.storage_type(),
            authoritative,
        )?
        else {
            continue;
        };
        if !novarocks_iceberg_functions::supports_theta_input_type(field.data_type()) {
            continue;
        }
        let input = StatisticsScanColumn::try_new(
            ordinal,
            Arc::<str>::from(field.name().as_str()),
            value_type,
        )?;
        let artifact = StatisticsArtifactIdentity::try_new(
            vec![field_id],
            crate::iceberg::puffin::APACHE_DATASKETCHES_THETA_V1,
        )?;
        requirements.push(StatisticsRequiredAggregation::try_new(
            input,
            novarocks_iceberg_functions::ICEBERG_THETA_AGGREGATE_NAME,
            artifact,
        )?);
    }
    WriteStatisticsContract::try_new(input, requirements)
}

fn resolve_statistics_field_with_declaration(
    iceberg_schema: &crate::iceberg::spec::Schema,
    field: &arrow::datatypes::Field,
    row_lineage: bool,
    value_type: &novarocks_scalar_types::FunctionValueType,
    storage_type: Option<&novarocks_scalar_types::FunctionValueType>,
    authoritative: &novarocks_connector_types::ConnectorWriteFieldRequest,
) -> Result<Option<(i32, novarocks_scalar_types::FunctionValueType)>, ConnectorError> {
    let candidates = iceberg_schema
        .as_struct()
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, candidate)| candidate.name.eq_ignore_ascii_case(field.name()))
        .collect::<Vec<_>>();
    let (_, iceberg_field) = match candidates.as_slice() {
        [] if row_lineage
            && matches!(
                field.name().as_str(),
                crate::row_lineage_synth::ICEBERG_ROW_ID_COL
                    | crate::row_lineage_synth::ICEBERG_LAST_UPDATED_SEQ_COL
            ) =>
        {
            return Ok(None);
        }
        [] => {
            return Err(invalid(format!(
                "Iceberg statistics input column `{}` is absent from the authoritative table schema",
                field.name()
            )));
        }
        [candidate] => *candidate,
        _ => {
            return Err(invalid(format!(
                "Iceberg statistics input column `{}` is ambiguous under case-insensitive resolution",
                field.name()
            )));
        }
    };
    let complete_matches = authoritative.execution_type() == Some(value_type)
        && authoritative.storage_type() == storage_type
        && authoritative.field().data_type() == field.data_type()
        && authoritative.field().is_nullable() == field.is_nullable();
    if !complete_matches {
        return Err(invalid(format!(
            "Iceberg statistics input column `{}` does not match the authoritative table field type/nullability",
            field.name()
        )));
    }
    // Provider preparation has already paired this immutable declaration with
    // the source field. Statistics pins reuse it; attributes never re-sign it.
    Ok(Some((iceberg_field.id, value_type.clone())))
}

/// Scoped rewrites retain the loaded immutable generation. No capacity is minted.
enum IcebergAdmissionStatisticsMetadata {
    Shared(Arc<TableMetadata>),
    Owned(Box<TableMetadata>),
}

impl IcebergAdmissionStatisticsMetadata {
    fn into_source_metadata(self) -> Arc<TableMetadata> {
        match self {
            Self::Shared(value) => value,
            Self::Owned(value) => Arc::new(*value),
        }
    }

    fn for_statistics(
        &self,
        prospective: Option<&TableMetadata>,
        shared: bool,
    ) -> Result<Self, ConnectorError> {
        if shared {
            match (self, prospective) {
                (Self::Shared(original), None) => Ok(Self::Shared(Arc::clone(original))),
                _ => Err(invalid(
                    "Iceberg admission lost its original immutable metadata owner",
                )),
            }
        } else {
            Ok(Self::Owned(Box::new(
                prospective.unwrap_or_else(|| self.as_ref()).clone(),
            )))
        }
    }
}

impl AsRef<TableMetadata> for IcebergAdmissionStatisticsMetadata {
    fn as_ref(&self) -> &TableMetadata {
        match self {
            Self::Shared(value) => value.as_ref(),
            Self::Owned(value) => value.as_ref(),
        }
    }
}

impl std::ops::Deref for IcebergAdmissionStatisticsMetadata {
    type Target = TableMetadata;
    fn deref(&self) -> &TableMetadata {
        self.as_ref()
    }
}

// Design: ADR-0333 (docs/adr/ADR-0333-verify-materialized-view-refreshes-within-the-statement.md)
/// Validate the provider's own original base before classifying a moved main.
/// A malformed token or a token from another object/ref is not a race.
fn validate_publication_base(
    metadata: &TableMetadata,
    target_ref: &str,
    current_head: Option<i64>,
    declaration: &novarocks_connector_api::connector::ConnectorDocumentPublicationDeclaration,
    position_read: bool,
) -> Result<(), ConnectorError> {
    use crate::commit::model::{AGGREGATE_STATE_MAIN_ADVANCED, CommitOperation, MV_MAIN_ADVANCED};
    use crate::commit::write_shared::{
        mv_aggregate_state_base, mv_content_position_base, snapshot_token,
    };
    let conflict = |detail| {
        ConnectorError::from_domain(
            ConnectorErrorKind::InvalidRequest,
            crate::commit::commit_failure::validation_failure(
                CommitOperation::RefreshMaterializedView,
                detail,
            ),
        )
    };
    let mismatch = || {
        invalid(
            "Iceberg document publication base does not match the admitted object, ref and snapshot",
        )
    };
    let base = declaration.expected_base();
    base.validate()?;
    if let Some(head) = declaration.aggregate_state_head() {
        if base != &mv_aggregate_state_base(&metadata.uuid().to_string(), target_ref, head)? {
            return Err(mismatch());
        }
        if head.is_some_and(|snapshot| metadata.snapshot_by_id(snapshot).is_none()) {
            return Err(conflict(AGGREGATE_STATE_MAIN_ADVANCED));
        }
        // A legal empty incremental computation may not perform a write.
        // Every actual state write still asserts its admitted parent.
        return Ok(());
    }
    let original = declaration.fixed_result_head().unwrap_or(current_head);
    let snapshot = snapshot_token(original);
    if position_read {
        if !crate::commit::write_shared::matches_content_position_head(
            base, metadata, target_ref, original,
        ) {
            return Err(mismatch());
        }
    } else {
        let expected = ConnectorWriteBaseVersion::try_new(Bytes::from(format!(
            "iceberg/write-base/v1/{}/{target_ref}/{snapshot}",
            metadata.uuid()
        )))?;
        if base != &expected {
            return Err(mismatch());
        }
    }
    if original != current_head {
        return Err(conflict(MV_MAIN_ADVANCED));
    }
    if position_read && base != &mv_content_position_base(metadata, target_ref, original)? {
        return Err(mismatch());
    }
    Ok(())
}

#[path = "control/rewrite_begin.rs"]
mod rewrite_begin;
#[path = "control/rewrite_scope.rs"]
pub(crate) mod rewrite_scope;
#[path = "control/rewrite_source.rs"]
mod rewrite_source;

impl IcebergWriteSessionControl {
    async fn admit_async_with_rewrite_scope(
        &self,
        request: &ConnectorWriteBeginRequest,
        rewrite_capture: Option<&novarocks_connector_api::connector::ConnectorOriginalResultScope>,
    ) -> Result<
        (
            IcebergWriteCommitSession,
            Vec<crate::commit::write_stack::planning::IcebergWriteTargetPlan>,
            IcebergAdmissionStatisticsMetadata,
        ),
        ConnectorError,
    > {
        let formation_error = crate::distributed_rewrite::async_plan::formation_failure;
        let rewrite_scope = rewrite_capture
            .map(rewrite_scope::RewriteBeginScope::new)
            .transpose()
            .map_err(formation_error)?;
        if matches!(
            &request.flavor,
            ConnectorWriteSessionFlavor::ApplicationDocumentPublication { .. }
        ) {
            request.validate_document_publication()?;
            if let ConnectorWriteSessionFlavor::ApplicationDocumentPublication {
                declaration,
                shape,
            } = &request.flavor
                && (declaration.slot_update().is_some()
                    || declaration.storage_projection_digest().is_some())
                && (request.target_ref.as_str() != "main"
                    || *shape != ConnectorManagedPublicationShape::Data)
            {
                return Err(invalid(
                    "combined managed repartition requires one full main data publication",
                ));
            }
        }
        let (namespace, table_name) = request.table.rsplit_once('.').ok_or_else(|| {
            invalid("Iceberg write target must be a namespace-qualified table name")
        })?;
        use crate::catalog::admission::{
            CatalogAdmissionRequest, CatalogOperation, connector_unsupported,
        };
        let operation = match &request.flavor {
            ConnectorWriteSessionFlavor::Ordinary => match request.intent {
                novarocks_connector_api::connector::ConnectorWriteIntent::Append => {
                    CatalogOperation::Append
                }
                novarocks_connector_api::connector::ConnectorWriteIntent::RewriteDataFiles => {
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::Unsupported,
                        "Iceberg rewrite intent requires the original distributed rewrite session",
                    ));
                }
                novarocks_connector_api::connector::ConnectorWriteIntent::RowDelta => {
                    CatalogOperation::RowDelta
                }
            },
            ConnectorWriteSessionFlavor::StagedCreate(_) => CatalogOperation::CreateTable(
                crate::catalog::CatalogCreateIntent::CreateTableAsSelect,
            ),
            ConnectorWriteSessionFlavor::ApplicationDocumentPublication { .. } => {
                CatalogOperation::PublishDocuments
            }
            ConnectorWriteSessionFlavor::RowMutation { .. } => CatalogOperation::RowMutation,
            ConnectorWriteSessionFlavor::DistributedRewrite { .. } => {
                CatalogOperation::RewriteDataFiles
            }
        };
        self.runtime
            .novarocks_catalog()
            .admit(&CatalogAdmissionRequest::new(
                operation,
                crate::catalog::CatalogTableName::new(namespace, table_name),
            ))
            .map_err(connector_unsupported)?;
        if let ConnectorWriteSessionFlavor::ApplicationDocumentPublication { declaration, .. } =
            &request.flavor
            && declaration.storage_projection_digest().is_some()
        {
            super::repartition::admit_storage_alter(
                self.runtime.novarocks_catalog().as_ref(),
                namespace,
                table_name,
            )?;
        }
        if let ConnectorWriteSessionFlavor::ApplicationDocumentPublication { declaration, .. } =
            &request.flavor
            && declaration.slot_update().is_some()
        {
            self.runtime
                .novarocks_catalog()
                .admit(&CatalogAdmissionRequest::new(
                    CatalogOperation::UpdateDocuments,
                    crate::catalog::CatalogTableName::new(namespace, table_name),
                ))
                .map_err(connector_unsupported)?;
        }
        let target_ref = request.target_ref.as_str();
        let frozen_rewrite = match &request.flavor {
            ConnectorWriteSessionFlavor::DistributedRewrite { frozen, .. } => {
                if request.intent
                    != novarocks_connector_api::connector::ConnectorWriteIntent::RewriteDataFiles
                {
                    return Err(invalid(
                        "Iceberg distributed rewrite session lost its exact rewrite intent",
                    ));
                }
                frozen.validate_owner(&self.key)?;
                let content = frozen
                    .value::<crate::distributed_rewrite::FrozenRewritePlanContent>(
                        self.key.instance_id.as_str(),
                    )?;
                if content.namespace != namespace
                    || content.table != table_name
                    || content.target_ref != target_ref
                    || content.operation_kind
                        != novarocks_connector_api::connector::REWRITE_DATA_FILES_KIND
                    || content.groups.is_empty()
                {
                    return Err(internal(
                        "Iceberg frozen rewrite header differs from the write request",
                    ));
                }
                content.validate_planning_observation()?;
                Some(content)
            }
            _ => None,
        };
        let row_mutation = match &request.flavor {
            ConnectorWriteSessionFlavor::RowMutation { admission } => {
                Some(crate::commit::row_mutation_preparation::open_admission(
                    &self.key, request, admission, namespace, table_name,
                )?)
            }
            _ => None,
        };
        // A staged target is likewise absent from the catalog until its
        // owning publication commits. Both flavors carry provider-authored
        // immutable facts to the session admission boundary.
        let staged = match &request.flavor {
            ConnectorWriteSessionFlavor::StagedCreate(target) => Some(
                crate::metadata::staged_target_metadata(&self.key.instance_id, target)?,
            ),
            _ => None,
        };
        let fixed_position_read = match &request.flavor {
            ConnectorWriteSessionFlavor::RowMutation { .. } => true,
            ConnectorWriteSessionFlavor::ApplicationDocumentPublication { shape, .. } => {
                *shape == ConnectorManagedPublicationShape::RowMutation
            }
            _ => false,
        };
        let (table, metadata) = match (&staged, &row_mutation, frozen_rewrite.as_ref()) {
            (Some(staged), _, _) => {
                if staged.namespace != namespace || staged.table != table_name {
                    return Err(invalid(
                        "Iceberg staged write target names a different table than its frozen facts",
                    ));
                }
                (
                    None,
                    IcebergAdmissionStatisticsMetadata::Owned(Box::new(staged.metadata.clone())),
                )
            }
            (None, Some(admission), _) => (
                None,
                IcebergAdmissionStatisticsMetadata::Shared(Arc::clone(&admission.metadata)),
            ),
            (None, None, Some(rewrite)) => (
                None,
                IcebergAdmissionStatisticsMetadata::Shared(Arc::clone(&rewrite.metadata)),
            ),
            (None, None, None) => {
                let physical = if fixed_position_read {
                    self.runtime
                        .observe_table_classified_for_request_with_snapshots_async(
                            namespace,
                            table_name,
                            &request.context,
                            crate::catalog::SnapshotLoading::All,
                        )
                        .await
                        .map_err(|(_, message)| message)
                } else if matches!(
                    &request.flavor,
                    ConnectorWriteSessionFlavor::ApplicationDocumentPublication { .. }
                ) {
                    self.runtime
                        .observe_table_classified_for_request_with_snapshots_async(
                            namespace,
                            table_name,
                            &request.context,
                            crate::catalog::SnapshotLoading::Refs,
                        )
                        .await
                        .map_err(|(_, message)| message)
                } else {
                    self.runtime
                        .load_table_for_request_async(namespace, table_name, &request.context)
                        .await
                }
                .map_err(|error| unavailable(error.to_string()))?;
                let table = physical.into_table();
                let metadata =
                    IcebergAdmissionStatisticsMetadata::Owned(Box::new(table.metadata().clone()));
                (Some(table), metadata)
            }
        };
        if let ConnectorWriteSessionFlavor::ApplicationDocumentPublication { declaration, shape } =
            &request.flavor
        {
            let admitted_target = declaration.admission().target();
            if admitted_target.namespace.as_ref() != namespace
                || admitted_target.table.as_ref() != table_name
                || admitted_target.instance_id != self.key.instance_id
                || declaration.admission().owner() != &self.key
                || declaration.admission().catalog_handle()
                    != self.adapter.binding().catalog_handle()
            {
                return Err(invalid(
                    "Iceberg document publication does not match the exact live target object",
                ));
            }
            if let Err(error) = crate::document_storage::observation::validate_expected_object(
                declaration.target_object_id(),
                &metadata,
            ) {
                return Err(if declaration.aggregate_state_storage().is_some() {
                    error
                } else {
                    invalid(
                        "Iceberg document publication does not match the exact live target object",
                    )
                });
            }
            if let Some(storage) = declaration.aggregate_state_storage() {
                let properties =
                    crate::document_storage::keyed::view::parse_properties(metadata.properties())
                        .map_err(crate::document_storage::observation::keyed_read_error)?;
                crate::document_storage::keyed::aggregate_state::validate_owner(
                    &metadata,
                    &properties.slots,
                    storage,
                )?;
            } else if novarocks_connector_api::connector::is_aggregate_state_table_name(table_name)
            {
                return Err(invalid(
                    "Iceberg aggregate state requires an exact private publication",
                ));
            }
            // Technique alone does not decide the intent: an incremental
            // publication either only inserts or supersedes rows it already
            // published, and those are different Iceberg operations. The shape
            // is what separates them, and the caller declares it because the
            // input cannot be read for it. Every other pairing is refused
            // rather than mapped to a nearby operation.
            use novarocks_connector_api::connector::ConnectorWriteIntent;
            use novarocks_connector_api::connector::write_stack::ConnectorManagedPublicationShape;
            let expected_intent = match (declaration.technique(), shape) {
                (
                    novarocks_connector_api::connector::ConnectorManagedPublicationTechnique::Full,
                    ConnectorManagedPublicationShape::Data,
                ) => ConnectorWriteIntent::Append,
                (
                    novarocks_connector_api::connector::ConnectorManagedPublicationTechnique::Incremental,
                    ConnectorManagedPublicationShape::InsertOnlyChangeStream,
                ) => ConnectorWriteIntent::Append,
                (
                    novarocks_connector_api::connector::ConnectorManagedPublicationTechnique::Incremental,
                    ConnectorManagedPublicationShape::RowMutation,
                ) => ConnectorWriteIntent::RowDelta,
                // A metadata-only publication supersedes nothing and inserts
                // nothing: its inputs did not move, so it writes no rows at
                // all. It is an append because the one thing it must not do is
                // replace what the target already holds.
                (
                    novarocks_connector_api::connector::ConnectorManagedPublicationTechnique::MetadataOnly,
                    ConnectorManagedPublicationShape::Data,
                ) => ConnectorWriteIntent::Append,
                _ => {
                    return Err(invalid(
                        "Iceberg document publication technique and branch shape name no write operation",
                    ));
                }
            };
            if request.intent != expected_intent || request.target_ref.as_str() != "main" {
                return Err(invalid(
                    "Iceberg document publication intent or target ref contradicts its declaration",
                ));
            }
        }
        // The session is the write's admission point, so it applies the same
        // support guards the separate preparation call applies. Without this a
        // session would admit a write this table cannot encode, and only a
        // caller that happened to also prepare would find out. A staged target
        // is exempt: it is a table this statement is creating, so there is no
        // existing schema or spec history to be unsupported.
        if staged.is_none() {
            crate::commit::validation::ensure_iceberg_write_supported_from_metadata(&metadata)
                .map_err(|error| ConnectorError::new(ConnectorErrorKind::Unsupported, error))?;
            // Ordinary INSERT and ADD EQUALITY DELETE use this session instead
            // of the separate preparation call. Reuse their existing policies;
            // other input families and session flavors retain their own gates.
            if matches!(request.flavor, ConnectorWriteSessionFlavor::Ordinary)
                && request.purpose == ConnectorWriteAdmissionPurpose::OrdinaryDml
            {
                let denied = match &request.input {
                    ConnectorWriteInputRequest::Data { .. } => {
                        let target_fqn =
                            format!("{}.{}", self.key.instance_id.as_str(), request.table);
                        crate::commit::write_preparation::insert_intent_support_denial(
                            &metadata,
                            request.intent,
                            request.target_ref.as_str(),
                            &target_fqn,
                        )
                    }
                    ConnectorWriteInputRequest::EqualityDelete { .. } => {
                        crate::commit::write_preparation::equality_delete_support_denial(&metadata)
                    }
                    _ => None,
                };
                if let Some(denied) = denied {
                    return Err(denied);
                }
            }
        }
        let current_base_snapshot_id = match (&staged, frozen_rewrite.as_ref()) {
            (Some(_), _) => None,
            (None, Some(rewrite)) => rewrite.base_snapshot_id,
            (None, None) => {
                crate::ref_snapshot::resolve_branch_head_snapshot_id(&metadata, target_ref)
                    .map_err(|error| invalid(error.to_string()))?
            }
        };
        let base_snapshot_id = match &request.flavor {
            ConnectorWriteSessionFlavor::ApplicationDocumentPublication { declaration, .. }
                if let Some(expected) = declaration.aggregate_state_head() =>
            {
                // An empty computation can settle without a send even if T
                // advanced. Any actual write still asserts this exact parent.
                expected
            }
            _ => current_base_snapshot_id,
        };
        if let ConnectorWriteSessionFlavor::ApplicationDocumentPublication { declaration, .. } =
            &request.flavor
        {
            validate_publication_base(
                &metadata,
                target_ref,
                current_base_snapshot_id,
                declaration,
                fixed_position_read,
            )?;
        }
        if let Some(base) = &request.base {
            if staged.is_some() {
                return Err(invalid(
                    "Iceberg staged write target has no base version to compare against",
                ));
            }
            base.validate()?;
        }
        let base_sequence_number = match frozen_rewrite.as_ref() {
            Some(rewrite) => rewrite.base_sequence_number,
            None => source_snapshot_sequence(&metadata, base_snapshot_id)?,
        };
        let facts = if let Some(scope) = rewrite_scope.as_ref() {
            let loaded = rewrite_source::loaded_facts(rewrite_source::LoadedFactsInput {
                metadata: &metadata,
                namespace,
                table: table_name,
                target_ref,
                base_snapshot_id,
                base_sequence_number,
                schema_id: metadata.current_schema_id(),
                spec_id: metadata.default_partition_spec_id(),
                format_version: format_version_number(&metadata),
                scope,
            })
            .map_err(rewrite_scope::own_error)
            .map_err(formation_error)?;
            loaded.into_facts()
        } else {
            IcebergWriteTableFacts::try_new(
                metadata.uuid().to_string(),
                namespace.to_string(),
                table_name.to_string(),
                metadata.location().to_string(),
                iceberg_data_location(&metadata),
                target_ref.to_string(),
                base_snapshot_id,
                base_sequence_number,
                metadata.current_schema_id(),
                metadata.default_partition_spec_id(),
                format_version_number(&metadata),
            )?
        };
        // A managed publication may replace the target's default partitioning
        // inside the same external commit that publishes its rows. Preparing it
        // here, before any branch is planned, is what lets the writers write
        // under the spec the commit is about to establish: a writer that used
        // the spec the table still has would stage files partitioned against a
        // spec the same commit retires.
        if let ConnectorWriteSessionFlavor::ApplicationDocumentPublication { declaration, .. } =
            &request.flavor
            && let Some(update) = declaration.slot_update()
            && !publication::slot_matches(&metadata, update)?
        {
            return Err(invalid(
                "Iceberg managed repartition slot value or writer no longer matches its admission",
            ));
        }
        let repartition = match &request.flavor {
            ConnectorWriteSessionFlavor::ApplicationDocumentPublication { declaration, .. }
                if declaration.aggregate_state_layout().is_some() =>
            {
                super::aggregate_state_layout::admit(declaration, &metadata)?
            }
            ConnectorWriteSessionFlavor::ApplicationDocumentPublication {
                declaration,
                ..
            } => declaration
                .partition_spec_replacement()
                .map(|replacement| {
                    let prepared = crate::commit::write_stack::repartition::prepare_managed_repartition(
                        &metadata,
                        replacement,
                        &request.context,
                    )?;
                    let expected = declaration.expected_committed_partitioning().ok_or_else(|| {
                        invalid(
                            "Iceberg document publication partition replacement is missing its exact preview",
                        )
                    })?;
                    if prepared.committed() != expected {
                        return Err(invalid(
                            "Iceberg document publication partition replacement no longer matches its exact preview",
                        ));
                    }
                    if prepared.storage_projection_digest()
                        != declaration.storage_projection_digest()
                    {
                        return Err(invalid(
                            "Iceberg document publication storage changes no longer match the exact writer preview",
                        ));
                    }
                    Ok(prepared)
                })
                .transpose()?,
            _ => None,
        };
        // The generation every writer is built against. Under a partition
        // replacement it is the prospective one; the session's own facts stay
        // on the generation the table currently holds, because that is what its
        // commit-time compare-and-swap has to match.
        let writer_metadata = repartition.as_ref().map_or(metadata.as_ref(), |prepared| {
            prepared.prospective_metadata()
        });
        let writer_facts = match &repartition {
            None => None,
            Some(_) => Some(IcebergWriteTableFacts::try_new(
                writer_metadata.uuid().to_string(),
                namespace.to_string(),
                table_name.to_string(),
                writer_metadata.location().to_string(),
                iceberg_data_location(writer_metadata),
                target_ref.to_string(),
                base_snapshot_id,
                base_sequence_number,
                writer_metadata.current_schema_id(),
                writer_metadata.default_partition_spec_id(),
                format_version_number(writer_metadata),
            )?),
        };
        let statistics_metadata = metadata.for_statistics(
            repartition
                .as_ref()
                .map(|prepared| prepared.prospective_metadata()),
            row_mutation.is_some()
                || matches!(
                    &request.flavor,
                    ConnectorWriteSessionFlavor::DistributedRewrite { .. }
                ),
        )?;
        let authored_input = if fixed_position_read {
            crate::commit::write_preparation::freeze_position_mutation_input(
                writer_metadata,
                target_ref,
                base_snapshot_id,
                &request.input,
                &request.context,
            )?
        } else if matches!(
            &request.flavor,
            ConnectorWriteSessionFlavor::DistributedRewrite { .. }
        ) {
            crate::commit::write_preparation::freeze_rewrite_write_input_request(
                writer_metadata,
                &request.input,
                &request.context,
            )?
        } else {
            crate::commit::write_preparation::freeze_write_input_request(
                writer_metadata,
                &request.input,
                &request.context,
            )?
        };
        crate::commit::write_preparation::validate_session_write_input_request(
            &request.input,
            &authored_input,
            &request.context,
        )?;
        let signed = if let Some(scope) = rewrite_scope.as_ref() {
            let signed = rewrite_source::signed_input(&facts, &authored_input, scope)
                .map_err(rewrite_scope::own_error)
                .map_err(formation_error)?;
            signed.into_shape()
        } else {
            sign_input_shape(&facts, &authored_input)?
        };
        let mutation_read = if fixed_position_read {
            let location = row_mutation
                .as_ref()
                .map(|admission| admission.metadata_location.as_str())
                .or_else(|| table.as_ref().and_then(|table| table.metadata_location()))
                .ok_or_else(|| {
                    invalid("Iceberg row mutation target has no immutable metadata location")
                })?;
            let snapshot = base_snapshot_id
                .map(|id| {
                    let snapshot = metadata
                        .snapshot_by_id(id)
                        .ok_or_else(|| corrupt("Iceberg row mutation source snapshot is absent"))?;
                    let schema = snapshot
                        .schema(&metadata)
                        .map_err(|err| corrupt(err.to_string()))?;
                    IcebergMutationSnapshot::try_new(
                        snapshot.manifest_list().to_owned(),
                        schema.schema_id(),
                    )
                })
                .transpose()?;
            Some(IcebergMutationReadRecipe::try_new(
                &facts,
                location.to_owned(),
                crate::read_snapshot::metadata_identity(&metadata).map_err(corrupt)?,
                snapshot,
            )?)
        } else {
            None
        };
        let configuration = self.runtime.control_state().configuration();
        let mut write_config = configuration.write;
        if let Some(value) = request
            .catalog_session
            .get(crate::catalog_config::MAX_PARTITIONS_PER_WRITER_SESSION_PROPERTY)
        {
            match value {
                novarocks_connector_api::connector::read_stack::SessionPropertyValue::Integer(
                    limit,
                ) if *limit > 0 && (*limit as u32) <= write_config.max_partitions_per_writer() => {
                    write_config.max_partitions_per_writer = *limit as u32;
                }
                _ => {
                    return Err(invalid(
                        "Admitted max_partitions_per_writer is outside the Iceberg catalog limit",
                    ));
                }
            }
        } else if configuration
            .session
            .is_private(crate::catalog_config::MAX_PARTITIONS_PER_WRITER_SESSION_PROPERTY)
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "Iceberg catalog write requires a distributable value for max_partitions_per_writer",
            ));
        }
        let material = IcebergSessionMaterial {
            write_binding: self.adapter.binding().clone(),
            write_partition_spec_id: writer_metadata.default_partition_spec_id(),
            data_output: freeze_writer_output(writer_metadata.properties(), write_config)?,
            data_recipe: if let Some(scope) = rewrite_scope.as_ref() {
                rewrite_source::data_recipe(
                    writer_metadata,
                    matches!(signed, ConnectorWriteInputShape::RowLineage { .. }),
                    scope,
                )
                .map_err(rewrite_scope::own_error)
                .map_err(formation_error)?
            } else {
                data_branch_recipe(
                    writer_metadata,
                    matches!(signed, ConnectorWriteInputShape::RowLineage { .. }),
                )?
                .with_aggregate_state_sort_fields(match &request.flavor {
                    ConnectorWriteSessionFlavor::ApplicationDocumentPublication {
                        declaration,
                        ..
                    } if declaration.aggregate_state_storage().is_some() => {
                        aggregate_state_sort_fields(writer_metadata, &request.context)?
                    }
                    _ => Vec::new(),
                })?
            },
            // The match key needs the frozen Iceberg schema to turn a column
            // name into a field id, so it is resolved here rather than in the
            // pure branch planner.
            equality: match &signed {
                ConnectorWriteInputShape::EqualityDelete { equality_fields } => {
                    Some(equality_delete_recipe(
                        writer_metadata,
                        equality_fields,
                        &format!("{}.{}", self.key.instance_id.as_str(), request.table),
                    )?)
                }
                _ => None,
            },
            table: facts,
            input: signed,
        };

        let plan = match &request.flavor {
            // A staged create writes data into an empty target, which is the
            // same branch shape an append has -- one data branch. What differs
            // is where the commit happens, and that is the flavor's business,
            // not the branch planner's.
            ConnectorWriteSessionFlavor::Ordinary
            | ConnectorWriteSessionFlavor::StagedCreate(_) => {
                plan_ordinary_branches(flavor_for(request)?, &material)?
            }
            ConnectorWriteSessionFlavor::ApplicationDocumentPublication { declaration, shape } => {
                plan_document_publication_branches(
                    &material,
                    IcebergDocumentPublicationFacts::new(declaration.as_ref().clone(), *shape),
                )?
            }
            ConnectorWriteSessionFlavor::RowMutation { .. } => {
                plan_row_mutation_branches(&material)?
            }
            ConnectorWriteSessionFlavor::DistributedRewrite { .. } => {
                let content = frozen_rewrite
                    .ok_or_else(|| internal("Iceberg rewrite lost its frozen plan"))?;
                plan_distributed_rewrite_branches(&material, &content.groups)?
            }
        };
        let IcebergSessionFlavorPlan {
            flavor,
            document_publication,
            rewrite_inputs,
            branches,
        } = plan;
        let session_id = IcebergWriteSessionId::new();
        let endpoint_digest =
            crate::read_snapshot::metadata_identity_digest(&metadata).map_err(corrupt)?;
        let creation = IcebergCreationScope::try_new(
            session_id,
            *uuid::Uuid::now_v7().as_bytes(),
            endpoint_digest,
        )?;
        let (handle, mut targets) = plan_branch_session(
            session_id,
            IcebergBranchSessionPlanInput {
                flavor,
                purpose: request.purpose,
                table: material.table,
                base_version_digest: request.base.as_ref().map(|base| base.digest()),
                document_publication,
                staged_metadata: staged.map(|staged| Arc::new(staged.metadata)),
                rewrite_inputs,
                repartition,
                writer_table: writer_facts,
                branches,
            },
        )?;
        let handle = handle.try_with_creation_scope(creation)?;
        targets = targets
            .into_iter()
            .map(|target| target.with_creation_scope(creation))
            .collect();
        let handle = if let Some(recipe) = mutation_read {
            targets = targets
                .into_iter()
                .map(|target| {
                    use super::domain::IcebergWriteBranch;
                    match target.branch() {
                        IcebergWriteBranch::DeletionVector => {
                            let group = position_contribution_group(session_id, &target)?;
                            target.with_position_materialization(recipe.clone(), Some(group))
                        }
                        IcebergWriteBranch::PositionDelete => {
                            target.with_position_materialization(recipe.clone(), None)
                        }
                        _ => Ok(target),
                    }
                })
                .collect::<Result<_, ConnectorError>>()?;
            handle.with_mutation_read(recipe)
        } else {
            handle
        };
        let handle = if let Some(content) = frozen_rewrite {
            if rewrite_scope.is_some() && content.removal_retention.is_none() {
                return Err(internal(
                    "Iceberg rewrite removals lost their original metadata guard",
                ));
            }
            if targets.len() != content.groups.len() {
                return Err(internal(
                    "Iceberg rewrite branch count differs from frozen groups",
                ));
            }
            targets = targets
                .into_iter()
                .zip(&content.groups)
                .map(|(target, group)| {
                    let digest: [u8; 32] =
                        crate::distributed_rewrite::decode_digest(&group.group_digest_hex)
                            .map_err(|error| internal(error.to_string()))?;
                    Ok(target.with_rewrite_group_digest(digest))
                })
                .collect::<Result<Vec<_>, ConnectorError>>()?;
            let payload_byte_author = rewrite_capture
                .map(|capture| {
                    capture
                        .payload_byte_author()
                        .ok_or_else(|| internal("Iceberg rewrite lost its original byte author"))?
                        .try_clone()
                        .map_err(|error| internal(error.to_string()))
                })
                .transpose()?;
            handle.with_frozen_rewrite_removals(
                Arc::clone(&content.removals),
                content.removal_retention.clone(),
                payload_byte_author,
            )?
        } else {
            handle
        };
        let handle = if let Some(admission) = row_mutation {
            let handle = handle.with_row_mutation_isolation(admission.isolation);
            handle.with_active_receiving(|received| {
                received.bind_rewritten_target(
                    self.key.clone(),
                    crate::commit::conflict_scope::RewrittenTargetBinding {
                        table_uuid: metadata.uuid(),
                        snapshot_id: base_snapshot_id,
                        preparation_identity: admission.preparation_identity.clone(),
                    },
                    metadata.as_ref(),
                )
            })?;
            handle
        } else {
            handle
        };
        let handle = if handle.flavor() == IcebergWriteFlavor::StagedCreate {
            handle
        } else {
            handle.with_source_metadata(metadata.into_source_metadata())?
        };
        Ok((handle, targets, statistics_metadata))
    }
}

pub(super) fn iceberg_data_location(metadata: &TableMetadata) -> String {
    metadata
        .properties()
        .get("write.data.path")
        .cloned()
        .unwrap_or_else(|| format!("{}/data", metadata.location().trim_end_matches('/')))
}

fn source_snapshot_sequence(
    metadata: &TableMetadata,
    snapshot_id: Option<i64>,
) -> Result<i64, ConnectorError> {
    match snapshot_id {
        None => Ok(0),
        Some(id) => metadata
            .snapshot_by_id(id)
            .map(|snapshot| snapshot.sequence_number())
            .ok_or_else(|| corrupt("Admitted source snapshot is absent from table metadata")),
    }
}

fn format_version_number(metadata: &TableMetadata) -> u8 {
    match metadata.format_version() {
        crate::iceberg::spec::FormatVersion::V1 => 1,
        crate::iceberg::spec::FormatVersion::V2 => 2,
        _ => 3,
    }
}

/// Pick the flavor an *ordinary* begin request describes.
///
/// An unsupported combination fails here rather than being coerced into the
/// nearest supported one.
fn flavor_for(request: &ConnectorWriteBeginRequest) -> Result<IcebergWriteFlavor, ConnectorError> {
    use novarocks_connector_api::connector::ConnectorWriteIntent;

    let flavor = match (request.intent, &request.input) {
        (ConnectorWriteIntent::Append, ConnectorWriteInputRequest::Data { .. }) => {
            if matches!(request.flavor, ConnectorWriteSessionFlavor::StagedCreate(_)) {
                IcebergWriteFlavor::StagedCreate
            } else {
                IcebergWriteFlavor::Append
            }
        }
        (ConnectorWriteIntent::RowDelta, ConnectorWriteInputRequest::EqualityDelete { .. }) => {
            IcebergWriteFlavor::EqualityDelete
        }
        _ => {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "Iceberg ordinary write requires its data or equality-delete input; position changes require the fixed row-mutation session",
            ));
        }
    };
    Ok(flavor)
}

/// Sign the caller's requested fields into a provider-owned input shape.
///
/// The token is preparation-local and derived from the exact table generation,
/// so a binding minted for one session cannot be replayed into another.
fn sign_input_shape(
    facts: &IcebergWriteTableFacts,
    request: &ConnectorWriteInputRequest,
) -> Result<ConnectorWriteInputShape, ConnectorError> {
    let sign = |tag: &str, fields: &[ConnectorWriteFieldRequest]| {
        fields
            .iter()
            .enumerate()
            .map(|(index, field)| {
                let mut hasher = Sha256::new();
                hasher.update(b"novarocks.iceberg.write-stack.field.v2\0");
                hasher.update(facts.table_uuid().as_bytes());
                hasher.update([0]);
                hasher.update(facts.target_ref().as_bytes());
                hasher.update([0]);
                hasher.update(tag.as_bytes());
                hasher.update([0]);
                hasher.update(index.to_be_bytes());
                hasher.update(field.field().name().as_bytes());
                hasher.update([0]);
                hasher.update(format!("{:?}", field.field().data_type()).as_bytes());
                hasher.update([u8::from(field.field().is_nullable())]);
                novarocks_connector_types::write_input_projection_identity_observed(
                    field.execution_type(),
                    field.storage_type(),
                    |bytes| {
                        hasher.update(bytes);
                        Ok::<(), ConnectorError>(())
                    },
                )?;
                let token = ConnectorWriteFieldToken::from_bytes(hasher.finalize().into());
                let binding = ConnectorWriteFieldBinding::try_new_typed(
                    token,
                    field.field().clone(),
                    field
                        .execution_type()
                        .ok_or_else(|| {
                            invalid("Iceberg session field has no frozen complete declaration")
                        })?
                        .clone(),
                )?;
                match field.storage_type() {
                    Some(storage) => binding.with_storage_type(storage.clone()),
                    None => Ok(binding),
                }
            })
            .collect::<Result<Vec<_>, ConnectorError>>()
    };
    let shape = match request {
        ConnectorWriteInputRequest::Data { fields } => ConnectorWriteInputShape::Data {
            fields: sign("data", fields)?,
        },
        ConnectorWriteInputRequest::RowLineage {
            data_fields,
            row_identity_fields,
        } => ConnectorWriteInputShape::RowLineage {
            data_fields: sign("row-lineage-data", data_fields)?,
            row_identity_fields: sign("row-lineage-identity", row_identity_fields)?,
        },
        ConnectorWriteInputRequest::PositionDelete {
            identity_fields,
            partition_source_fields,
        } => ConnectorWriteInputShape::PositionDelete {
            identity_fields: sign("position-delete-identity", identity_fields)?,
            partition_source_fields: sign("position-delete-partition", partition_source_fields)?,
        },
        ConnectorWriteInputRequest::DeletionVector {
            identity_fields,
            partition_source_fields,
        } => ConnectorWriteInputShape::DeletionVector {
            identity_fields: sign("deletion-vector-identity", identity_fields)?,
            partition_source_fields: sign("deletion-vector-partition", partition_source_fields)?,
        },
        ConnectorWriteInputRequest::EqualityDelete { equality_fields } => {
            ConnectorWriteInputShape::EqualityDelete {
                equality_fields: sign("equality-delete", equality_fields)?,
            }
        }
    };
    shape.validate()?;
    Ok(shape)
}

/// Resolve the equality-delete match key against the frozen table generation.
///
/// A column name alone is not a match key: Iceberg records the *field ids* on
/// the manifest, and a reader applies the delete by id. Resolving them here,
/// against the same metadata the session froze, is what makes a renamed or
/// absent column a refusal instead of a delete that matches nothing.
pub(crate) fn equality_delete_recipe(
    metadata: &TableMetadata,
    fields: &[ConnectorWriteFieldBinding],
    target_fqn: &str,
) -> Result<crate::commit::write_stack::domain::IcebergEqualityDeleteRecipe, ConnectorError> {
    use crate::commit::write_stack::domain::{
        IcebergEqualityDeleteColumnFacts, IcebergEqualityDeleteRecipe,
    };

    // A partitioned equality delete would have to decide which partition each
    // matched row lives in without ever reading one, so it stays refused rather
    // than written into an arbitrary partition.
    if !metadata.default_partition_spec().is_unpartitioned() {
        return Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "Iceberg equality-delete writer supports only unpartitioned tables",
        ));
    }
    let schema = metadata.current_schema();
    let mut projected = Vec::with_capacity(fields.len());
    let columns = fields
        .iter()
        .map(|binding| {
            let field = binding.field();
            let mut candidates = schema
                .as_struct()
                .fields()
                .iter()
                .filter(|candidate| candidate.name.eq_ignore_ascii_case(field.name()));
            let iceberg_field = candidates.next().ok_or_else(|| {
                invalid(format!(
                    "Iceberg equality-delete field `{}` is absent from the frozen schema",
                    field.name()
                ))
            })?;
            if candidates.next().is_some() {
                return Err(invalid(format!(
                    "Iceberg equality-delete field `{}` is ambiguous in the frozen schema",
                    field.name()
                )));
            }
            crate::commit::frozen_write::validate_writer_type(&iceberg_field.field_type).map_err(
                |message| {
                    ConnectorError::new(
                        ConnectorErrorKind::Unsupported,
                        format!(
                            "{message}: table `{target_fqn}`, column `{}`",
                            iceberg_field.name
                        ),
                    )
                },
            )?;
            projected.push(iceberg_field.clone());
            IcebergEqualityDeleteColumnFacts::try_new(field.name().to_string(), iceberg_field.id)
        })
        .collect::<Result<Vec<_>, ConnectorError>>()?;
    let projection = crate::iceberg::spec::Schema::builder()
        .with_schema_id(schema.schema_id())
        .with_fields(projected)
        .build()
        .map_err(|error| invalid(format!("project Iceberg equality-delete schema: {error}")))?;
    let field_schema_json = serde_json::to_string(&projection)
        .map_err(|error| invalid(format!("freeze Iceberg equality-delete schema: {error}")))?;
    IcebergEqualityDeleteRecipe::try_new(columns, field_schema_json)
}

/// Derive the data branch's partitioning and schema recipe from the frozen
/// table metadata.
fn data_branch_recipe(
    metadata: &TableMetadata,
    row_lineage: bool,
) -> Result<IcebergDataBranchRecipe, ConnectorError> {
    let schema = metadata.current_schema();
    let spec = metadata.default_partition_spec();
    let mut sources = Vec::with_capacity(spec.fields().len());
    let mut names = Vec::with_capacity(spec.fields().len());
    let mut transforms = Vec::with_capacity(spec.fields().len());
    for field in spec.fields() {
        let source = schema.field_by_id(field.source_id).ok_or_else(|| {
            corrupt(format!(
                "Iceberg partition field {} names unknown source id {}",
                field.name, field.source_id
            ))
        })?;
        sources.push(source.name.clone());
        names.push(field.name.clone());
        transforms.push(field.transform.to_string());
    }
    IcebergDataBranchRecipe::try_new(
        Some(
            serde_json::to_string(schema.as_ref())
                .map_err(|error| invalid(format!("freeze Iceberg target schema: {error}")))?,
        ),
        sources,
        names,
        transforms,
        row_lineage,
    )
}

fn aggregate_state_sort_fields(
    metadata: &TableMetadata,
    control: &ConnectorRequestContext,
) -> Result<Vec<i32>, ConnectorError> {
    use crate::iceberg::spec::{NullOrder, SortDirection, Transform};
    let schema = metadata.current_schema();
    let mut fields = Vec::new();
    for field in &metadata.default_sort_order().fields {
        validate_context(control)?;
        if field.transform != Transform::Identity
            || field.direction != SortDirection::Ascending
            || field.null_order != NullOrder::Last
            || !crate::commit::data_writer::supports_aggregate_state_sort(schema, field.source_id)
        {
            return Ok(Vec::new());
        }
        fields.push(field.source_id);
    }
    Ok(fields)
}

/// Same first-party write-control factory geometry as the running session.
/// This constructs no catalog, credential, session, I/O, or dummy future.
pub fn write_control_io_geometry() -> Result<
    novarocks_connector_api::connector::ConnectorMetadataMaintenanceIoGeometry,
    ConnectorError,
> {
    let actual_io = crate::commit::operation::OperationLimits::default().io_requests as usize;
    let io = std::num::NonZeroUsize::new(actual_io)
        .ok_or_else(|| internal("write operation I/O inventory is empty"))?;
    let future = write_control_future_bytes(IcebergWriteSessionControl::begin_write_original)
        .max(write_control_future_bytes(
            IcebergWriteSessionControl::finish_write_original,
        ))
        .max(write_control_future_bytes(
            IcebergWriteSessionControl::adjudicate_session_request_original,
        ))
        .max(write_control_future_bytes(
            IcebergWriteSessionControl::abort_write_original,
        ))
        .max(write_control_future_bytes3(
            IcebergWriteSessionControl::finish_write_needed_original,
        ))
        .max(write_control_future_bytes3(
            IcebergWriteSessionControl::adjudicate_session_needed_original,
        ));
    let fixed = crate::commit::operation::IcebergCommitOperation::fixed_backing_bytes()
        .map_err(|e| internal(e.to_string()))?
        .checked_add(IcebergWriteCommitSession::fixed_backing_bytes())
        .and_then(|n| {
            n.checked_add(crate::commit::attempt::observation::PublicationJournal::<
                ConnectorWriteReceipt,
            >::fixed_backing_bytes())
        })
        .and_then(|n| n.checked_add(future))
        .and_then(|n| {
            n.checked_add(
                crate::fs_io::governed_writer_backing_bytes()
                    .ok()?
                    .checked_mul(actual_io)?,
            )
        })
        .ok_or_else(|| internal("write source geometry overflow"))?;
    let fixed = std::num::NonZeroU64::new(
        u64::try_from(fixed).map_err(|_| internal("write source geometry overflow"))?,
    )
    .ok_or_else(|| internal("write source geometry is empty"))?;
    // The payload identity strings and their one JSON output buffer can coexist.
    // The existing SPI carrier limit bounds this encoding estimate; it adds no quota.
    let initial = novarocks_connector_types::MAX_EXTERNAL_MUTATION_EVIDENCE_BYTES
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(std::mem::size_of::<IcebergWriteSessionEvidenceV5>()))
        .ok_or_else(|| internal("write initial evidence geometry overflow"))?;
    let initial = std::num::NonZeroU64::new(
        u64::try_from(initial).map_err(|_| internal("write initial payload geometry overflow"))?,
    )
    .ok_or_else(|| internal("write initial payload geometry is empty"))?;
    Ok(
        novarocks_connector_api::connector::ConnectorMetadataMaintenanceIoGeometry::new(
            io, fixed, initial,
        ),
    )
}

impl novarocks_connector_api::connector::write_stack::session::ConnectorWriteControl
    for IcebergWriteSessionControl
{
    fn rewrite_begin_initial_dependencies(
        &self,
    ) -> Result<Vec<novarocks_resource_api::SharedDependency>, ConnectorError> {
        self.runtime.metadata_action_initial_dependencies()
    }

    fn rewrite_begin_cpu_author(&self) -> Option<(ConnectorProviderBindingKey, std::any::TypeId)> {
        Some((
            self.key.clone(),
            std::any::TypeId::of::<rewrite_begin::RewriteBeginOriginal>(),
        ))
    }
    fn prepare_rewrite_begin_source_in(
        self: Arc<Self>,
        request: &mut Option<ConnectorWriteBeginRequest>,
        original: novarocks_connector_api::connector::ConnectorOriginalResultScope,
        receiving: &mut Option<
            Arc<dyn novarocks_connector_api::connector::ConnectorRewriteWriteBeginSource>,
        >,
    ) -> Result<(), ConnectorError> {
        rewrite_begin::prepare_in(self, request, original, receiving)
    }

    fn binding_key(&self) -> &ConnectorProviderBindingKey {
        &self.key
    }

    fn io_profile(
        &self,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorMetadataMaintenanceIoProfile,
        ConnectorError,
    > {
        let geometry = write_control_io_geometry()?;
        novarocks_connector_api::connector::ConnectorMetadataMaintenanceIoProfile::try_new(
            geometry.max_concurrent_io(),
            geometry.metadata_bytes(),
            geometry.initial_owned_bytes(),
            self.runtime.metadata_action_initial_dependencies()?,
        )
    }

    fn cleanup_responsibility(
        &self,
        commit: &novarocks_connector_api::connector::write_stack::ConnectorWriteCommitSession,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorMetadataCleanupResponsibility,
        ConnectorError,
    > {
        Ok(self
            .adapter
            .commit_session(commit)?
            .cleanup_responsibility())
    }

    fn existing_finalization_context(
        &self,
        commit: &novarocks_connector_api::connector::write_stack::ConnectorWriteCommitSession,
    ) -> Result<Option<ConnectorRequestContext>, ConnectorError> {
        self.adapter
            .commit_session(commit)?
            .existing_finalization_context()
    }

    fn begin_write_async(
        &self,
        request: ConnectorWriteBeginRequest,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<ConnectorWriteSessionPlan, ConnectorError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(self.begin_write_original(request))
    }

    fn finish_write_async<'a>(
        &'a self,
        request: ConnectorWriteFinishRequestRef<'a>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<ExternalMutationOutcome<ConnectorWriteReceipt>, ConnectorError>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(self.finish_write_original(request))
    }

    fn finish_write_with_needed_ready_async<'a>(
        &'a self,
        request: ConnectorWriteFinishRequestRef<'a>,
        receiving: &'a novarocks_connector_api::connector::write_stack::ConnectorWriteNeededReadyReceiving,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion,
                        ConnectorError,
                    >,
                > + Send
                + 'a,
        >,
    >{
        Box::pin(self.finish_write_needed_original(request, Some(receiving)))
    }
    fn reconcile_write_with_needed_ready_async<'a>(
        &'a self,
        request: ConnectorWriteSessionReconcileRequest<'a>,
        receiving: &'a novarocks_connector_api::connector::write_stack::ConnectorWriteNeededReadyReceiving,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion,
                        ConnectorError,
                    >,
                > + Send
                + 'a,
        >,
    >{
        Box::pin(self.adjudicate_session_needed_original(request, receiving))
    }

    fn abort_write_async<'a>(
        &'a self,
        request: ConnectorWriteSessionAbortRequest<'a>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<ConnectorWriteAbortOutcome, ConnectorError>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(self.abort_write_original(request))
    }

    fn reconcile_write_async<'a>(
        &'a self,
        request: ConnectorWriteSessionReconcileRequest<'a>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<ExternalMutationOutcome<ConnectorWriteReceipt>, ConnectorError>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(self.adjudicate_session_request_original(request))
    }

    fn begin_write(
        &self,
        request: ConnectorWriteBeginRequest,
    ) -> Result<ConnectorWriteSessionPlan, ConnectorError> {
        // Transitional whole-family bridge. The actual author is shared with
        // async INSERT; this boundary is removed with the remaining families.
        self.runtime
            .resources()
            .catalog_runtime()
            .block_on(self.begin_write_original(request))
            .map_err(unavailable)?
    }

    fn begin_write_query(
        &self,
        commit: &novarocks_connector_api::connector::write_stack::ConnectorWriteCommitSession,
        query: &ConnectorWriteQueryIdentity,
        targets: &[WriteTargetOrdinal],
        mut production: Option<Arc<dyn ConnectorWriteProductionProof>>,
        rewritten_target: Option<
            &novarocks_connector_api::connector::read_stack::runtime::ConnectorRewrittenTargetFact,
        >,
    ) -> Result<(), ConnectorError> {
        let handle = self.adapter.commit_session(commit)?;
        handle.with_active_receiving(|receiving| {
            receiving.begin_query(
                *query,
                targets,
                &mut production,
                handle.targets(),
                rewritten_target,
            )
        })
    }

    fn arrive_write_fragments(
        &self,
        commit: &novarocks_connector_api::connector::write_stack::ConnectorWriteCommitSession,
        query: &ConnectorWriteQueryIdentity,
        fragments: Vec<(WriteTargetOrdinal, ConnectorCommitFragment)>,
        author: &ConnectorPayloadRetentionGuard,
    ) -> Result<(), ConnectorError> {
        let handle = self.adapter.commit_session(commit)?;
        handle.with_active_receiving(|receiving| {
            receiving.arrive_original(handle, &self.adapter, *query, fragments, author)
        })
    }

    fn confirm_write_received(
        &self,
        commit: &novarocks_connector_api::connector::write_stack::ConnectorWriteCommitSession,
        query: &ConnectorWriteQueryIdentity,
    ) -> Result<(), ConnectorError> {
        let handle = self.adapter.commit_session(commit)?;
        handle.with_active_receiving(|receiving| receiving.confirm(*query))
    }

    fn received_logical_row_change(
        &self,
        commit: &novarocks_connector_api::connector::write_stack::ConnectorWriteCommitSession,
        context: &ConnectorRequestContext,
    ) -> Result<
        Option<novarocks_connector_api::connector::write_stack::ConnectorWriteRowChange>,
        ConnectorError,
    > {
        validate_context(context)?;
        let handle = self.adapter.commit_session(commit)?;
        let result = handle.with_active_receiving(|receiving| {
            receiving.require_complete()?;
            logical_rows::project(handle, receiving.compact_files().counts)
        })?;
        validate_context(context)?;
        Ok(result)
    }

    fn finish_write(
        &self,
        request: ConnectorWriteFinishRequest<'_>,
    ) -> Result<ExternalMutationOutcome<ConnectorWriteReceipt>, ConnectorError> {
        self.runtime
            .resources()
            .catalog_runtime()
            .block_on(async {
                self.finish_write_original(ConnectorWriteFinishRequestRef {
                    commit: request.commit,
                    row_count: request.row_count,
                    statistics: &request.statistics,
                    publication: &request.publication,
                    context: &request.context,
                    production: novarocks_connector_api::connector::write_stack::ConnectorWriteAbortProduction::Unproven,
                })
                .await
            })
            .map_err(|error| unavailable(error.to_string()))?
    }

    fn abort_write(
        &self,
        request: ConnectorWriteSessionAbortRequest<'_>,
    ) -> Result<ConnectorWriteAbortOutcome, ConnectorError> {
        if request.production == novarocks_connector_api::connector::write_stack::ConnectorWriteAbortProduction::CompleteReceived {
            return self.runtime.resources().catalog_runtime()
                .block_on(self.abort_write_original(request))
                .map_err(unavailable)?;
        }
        let handle = self.adapter.commit_session(request.commit)?;
        self.release_session(handle, request.production)
            .map(|(outcome, _)| outcome)
    }

    fn reconcile_write(
        &self,
        request: ConnectorWriteSessionReconcileRequest<'_>,
    ) -> Result<ExternalMutationOutcome<ConnectorWriteReceipt>, ConnectorError> {
        let handle = self.adapter.commit_session(request.commit)?;
        self.adjudicate_session(handle, &request.evidence, &request.context)
    }
}

#[cfg(test)]
mod statistics_contract_tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field};

    use super::{
        IcebergWriteSessionId, eager_proof_finalization, iceberg_write_phase_marker,
        resolve_statistics_field_with_declaration, validate_theta_properties,
    };
    use crate::iceberg::spec::{NestedField, PrimitiveType, Schema, Type};

    #[tokio::test]
    async fn frozen_source_sequence_tracks_its_ref_instead_of_the_global_allocator() {
        use crate::commit::fast_append::FastAppendPreparer;
        use crate::commit::model::AddedContent;
        use crate::commit::overwrite::preparer_tests::{Fixture, data};
        use crate::iceberg::spec::{FormatVersion, SnapshotReference, SnapshotRetention, Struct};
        let fixture = Fixture::new();
        let metadata = fixture.metadata(FormatVersion::V3);
        let initial = fixture.intent(
            &metadata,
            "main",
            vec![
                AddedContent::new_logical_data(
                    data("file:///initial.parquet", 3, Struct::empty()),
                    0,
                )
                .unwrap(),
            ],
        );
        let (metadata, _) = fixture.stage(metadata, &initial, &FastAppendPreparer).await;
        let main = metadata.snapshot_for_ref("main").unwrap().snapshot_id();
        let metadata = metadata
            .into_builder(None)
            .set_ref(
                "dev",
                SnapshotReference::new(
                    main,
                    SnapshotRetention::Branch {
                        min_snapshots_to_keep: None,
                        max_snapshot_age_ms: None,
                        max_ref_age_ms: None,
                    },
                ),
            )
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let next = fixture.intent(
            &metadata,
            "dev",
            vec![
                AddedContent::new_logical_data(
                    data("file:///other-branch.parquet", 2, Struct::empty()),
                    0,
                )
                .unwrap(),
            ],
        );
        let (metadata, _) = fixture.stage(metadata, &next, &FastAppendPreparer).await;
        assert_eq!(metadata.last_sequence_number(), 2);
        assert_eq!(
            super::source_snapshot_sequence(&metadata, Some(main)).unwrap(),
            1
        );
        assert_eq!(
            super::source_snapshot_sequence(
                &metadata,
                Some(metadata.snapshot_for_ref("dev").unwrap().snapshot_id())
            )
            .unwrap(),
            2
        );
        assert_eq!(super::source_snapshot_sequence(&metadata, None).unwrap(), 0);
        assert!(super::source_snapshot_sequence(&metadata, Some(-1)).is_err());
    }

    fn schema(fields: Vec<Arc<NestedField>>) -> Schema {
        Schema::builder()
            .with_fields(fields)
            .build()
            .expect("schema")
    }

    // Existing source-domain oracles also pass through the production resolver.
    // The frozen declaration is independent of the supplied Field attributes.
    fn resolve_statistics_field(
        iceberg: &Schema,
        arrow: &arrow::datatypes::Schema,
        field: &Field,
        lineage: bool,
        value: &novarocks_scalar_types::FunctionValueType,
    ) -> Result<
        Option<(i32, novarocks_scalar_types::FunctionValueType)>,
        novarocks_connector_types::ConnectorError,
    > {
        let original = arrow
            .fields()
            .iter()
            .find(|candidate| candidate.name().eq_ignore_ascii_case(field.name()))
            .expect("fixture source field");
        let declaration = novarocks_connector_types::ConnectorWriteFieldRequest::try_new_typed(
            original.as_ref().clone(),
            value.clone(),
        )?;
        resolve_statistics_field_with_declaration(
            iceberg,
            field,
            lineage,
            value,
            None,
            &declaration,
        )
    }

    #[test]
    fn statistics_canonical_bytes_preserve_storage_identity_and_reject_forged_width() {
        use novarocks_connector_types::ConnectorWriteFieldRequest;
        use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};
        let iceberg = schema(vec![Arc::new(NestedField::required(
            31,
            "payload",
            Type::Primitive(PrimitiveType::Fixed(4)),
        ))]);
        let input = FunctionValueType::new(DataType::Binary, false);
        let storage = FunctionValueType::new(DataType::FixedSizeBinary(4), false);
        let field = Field::new("payload", DataType::Binary, false);
        let declaration = ConnectorWriteFieldRequest::try_new_typed(field.clone(), input.clone())
            .unwrap()
            .with_storage_type(storage.clone())
            .unwrap();
        let (id, actual) = resolve_statistics_field_with_declaration(
            &iceberg,
            &field,
            false,
            &input,
            Some(&storage),
            &declaration,
        )
        .unwrap()
        .unwrap();
        assert_eq!(id, 31);
        assert_eq!(actual, input);
        assert_eq!(actual.logical_type(), ValueLogicalType::Physical);
        for forged in [
            None,
            Some(FunctionValueType::new(DataType::FixedSizeBinary(8), false)),
        ] {
            assert!(
                resolve_statistics_field_with_declaration(
                    &iceberg,
                    &field,
                    false,
                    &input,
                    forged.as_ref(),
                    &declaration,
                )
                .is_err()
            );
        }
        let nominal = FunctionValueType::try_with_logical_type(
            DataType::Binary,
            false,
            ValueLogicalType::Hll,
        )
        .unwrap();
        assert!(
            resolve_statistics_field_with_declaration(
                &iceberg,
                &field,
                false,
                &nominal,
                Some(&storage),
                &declaration,
            )
            .is_err()
        );
    }

    #[test]
    fn write_phase_marker_identifies_session_attempt_and_phase_without_table_facts() {
        let session_id = IcebergWriteSessionId::from_bytes([1; 16]);
        assert_eq!(
            iceberg_write_phase_marker(session_id, 2, "puffin_write_exit", 37),
            "NOVAROCKS_ICEBERG_WRITE_PHASE session_id=01010101-0101-0101-0101-010101010101 attempt=2 phase=puffin_write_exit elapsed_ms=37"
        );
    }

    #[test]
    fn ambiguous_case_insensitive_statistics_field_is_rejected() {
        let iceberg = schema(vec![
            Arc::new(NestedField::required(
                1,
                "Foo",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::required(
                2,
                "foo",
                Type::Primitive(PrimitiveType::Long),
            )),
        ]);
        let arrow = crate::schema_mapping::sql_read_schema_from_iceberg(&iceberg)
            .expect("SQL read carrier");
        assert!(
            resolve_statistics_field(
                &iceberg,
                &arrow,
                &Field::new("FOO", DataType::Int64, false),
                false,
                &novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
            )
            .expect_err("ambiguous casing")
            .message()
            .contains("ambiguous")
        );
    }

    #[test]
    fn statistics_field_type_and_nullability_must_match_catalog_schema() {
        let iceberg = schema(vec![Arc::new(NestedField::required(
            1,
            "v",
            Type::Primitive(PrimitiveType::Long),
        ))]);
        let arrow = crate::schema_mapping::sql_read_schema_from_iceberg(&iceberg)
            .expect("SQL read carrier");
        for field in [
            Field::new("v", DataType::Int32, false),
            Field::new("v", DataType::Int64, true),
        ] {
            assert!(
                resolve_statistics_field(
                    &iceberg,
                    &arrow,
                    &field,
                    false,
                    &novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
                )
                .is_err()
            );
        }
    }

    #[test]
    fn write_statistics_uses_exact_uuid_field_id_and_keeps_fixed16_physical() {
        let iceberg = schema(vec![
            Arc::new(NestedField::optional(
                7,
                "u",
                Type::Primitive(PrimitiveType::Uuid),
            )),
            Arc::new(NestedField::required(
                8,
                "fixed",
                Type::Primitive(PrimitiveType::Fixed(16)),
            )),
        ]);
        let arrow = crate::schema_mapping::sql_read_schema_from_iceberg(&iceberg)
            .expect("SQL read carrier");
        let (uuid_id, uuid) = resolve_statistics_field(
            &iceberg,
            &arrow,
            &Field::new("U", DataType::FixedSizeBinary(16), true),
            false,
            &novarocks_scalar_types::FunctionValueType::try_with_logical_type(
                DataType::FixedSizeBinary(16),
                true,
                novarocks_scalar_types::ValueLogicalType::Uuid,
            )
            .unwrap(),
        )
        .expect("UUID source")
        .expect("UUID field");
        assert_eq!(uuid_id, 7);
        assert_eq!(
            uuid.logical_type(),
            novarocks_scalar_types::ValueLogicalType::Uuid
        );
        assert_eq!(uuid.data_type(), &DataType::FixedSizeBinary(16));
        let (fixed_id, fixed) = resolve_statistics_field(
            &iceberg,
            &arrow,
            &Field::new("fixed", DataType::FixedSizeBinary(16), false),
            false,
            &novarocks_scalar_types::FunctionValueType::new(DataType::FixedSizeBinary(16), false),
        )
        .expect("fixed source")
        .expect("fixed field");
        assert_eq!(fixed_id, 8);
        assert_eq!(
            fixed.logical_type(),
            novarocks_scalar_types::ValueLogicalType::Physical
        );
    }

    #[test]
    fn write_statistics_keeps_frozen_domains_independently_of_source_tags() {
        let iceberg = schema(vec![
            Arc::new(NestedField::optional(
                1,
                "h",
                Type::Primitive(PrimitiveType::Binary),
            )),
            Arc::new(NestedField::optional(
                2,
                "b",
                Type::Primitive(PrimitiveType::Binary),
            )),
            Arc::new(NestedField::optional(
                3,
                "n",
                Type::Primitive(PrimitiveType::Fixed(16)),
            )),
            Arc::new(NestedField::optional(
                4,
                "raw",
                Type::Primitive(PrimitiveType::Binary),
            )),
        ]);
        let properties = [(
            crate::schema_mapping::nominal_declaration::PROPERTY.into(),
            r#"{"version":1,"fields":[{"id":1,"domain":"hll"},{"id":2,"domain":"bitmap"}]}"#.into(),
        )]
        .into();
        let arrow = crate::scalar_integer_domain::sql_schema(&iceberg, &properties).unwrap();
        use novarocks_scalar_types::{NR_LOGICAL_TYPE_KEY, ValueLogicalType};
        for (ordinal, logical) in [
            ValueLogicalType::Hll,
            ValueLogicalType::Bitmap,
            ValueLogicalType::Physical,
            ValueLogicalType::Physical,
        ]
        .into_iter()
        .enumerate()
        {
            let field = arrow.field(ordinal);
            let frozen = novarocks_scalar_types::FunctionValueType::try_with_logical_type(
                field.data_type().clone(),
                true,
                logical,
            )
            .unwrap();
            let (field_id, actual) =
                resolve_statistics_field(&iceberg, &arrow, field, false, &frozen)
                    .unwrap()
                    .unwrap();
            assert_eq!(field_id, ordinal as i32 + 1);
            assert_eq!(actual.logical_type(), logical);
            let wrong_tag = if logical == ValueLogicalType::Hll {
                "bitmap"
            } else {
                "hll"
            };
            let forged =
                field
                    .clone()
                    .with_metadata(std::collections::HashMap::<String, String>::from([(
                        NR_LOGICAL_TYPE_KEY.into(),
                        wrong_tag.into(),
                    )]));
            let (_, actual) = resolve_statistics_field(&iceberg, &arrow, &forged, false, &frozen)
                .unwrap()
                .unwrap();
            assert_eq!(actual, frozen);
            assert_eq!(forged.metadata()[NR_LOGICAL_TYPE_KEY], wrong_tag);
        }
    }

    #[test]
    fn write_statistics_rejects_uuid_input_identity_and_carrier_conflicts() {
        let iceberg = schema(vec![Arc::new(NestedField::optional(
            7,
            "u",
            Type::Primitive(PrimitiveType::Uuid),
        ))]);
        let arrow = crate::schema_mapping::sql_read_schema_from_iceberg(&iceberg)
            .expect("SQL read carrier");
        for field in [
            Field::new("u", DataType::Utf8, true),
            Field::new("u", DataType::FixedSizeBinary(15), true),
            Field::new("u", DataType::FixedSizeBinary(16), false),
        ] {
            assert!(
                resolve_statistics_field(
                    &iceberg,
                    &arrow,
                    &field,
                    false,
                    &novarocks_scalar_types::FunctionValueType::try_with_logical_type(
                        DataType::FixedSizeBinary(16),
                        true,
                        novarocks_scalar_types::ValueLogicalType::Uuid
                    )
                    .unwrap(),
                )
                .is_err()
            );
        }
    }

    #[test]
    fn write_statistics_preserves_frozen_variant_and_rejects_source_carrier_conflict() {
        let iceberg = schema(vec![Arc::new(NestedField::optional(
            9,
            "v",
            Type::Variant(crate::iceberg::spec::VariantType),
        ))]);
        let arrow = crate::schema_mapping::sql_read_schema_from_iceberg(&iceberg)
            .expect("SQL read carrier");
        let field = Field::new("v", DataType::LargeBinary, true);
        let frozen = novarocks_scalar_types::FunctionValueType::try_with_logical_type(
            DataType::LargeBinary,
            true,
            novarocks_scalar_types::ValueLogicalType::Variant,
        )
        .unwrap();
        let (id, value_type) = resolve_statistics_field(&iceberg, &arrow, &field, false, &frozen)
            .expect("VARIANT input")
            .expect("VARIANT field");
        assert_eq!(id, 9);
        assert_eq!(
            value_type.logical_type(),
            novarocks_scalar_types::ValueLogicalType::Variant
        );
        assert_eq!(value_type.data_type(), &DataType::LargeBinary);
        let conflicting =
            field.with_metadata(std::collections::HashMap::<String, String>::from([(
                novarocks_scalar_types::NR_LOGICAL_TYPE_KEY.into(),
                "object".into(),
            )]));
        assert_eq!(
            resolve_statistics_field(&iceberg, &arrow, &conflicting, false, &frozen,)
                .unwrap()
                .unwrap()
                .1,
            frozen
        );
        assert!(
            resolve_statistics_field(
                &iceberg,
                &arrow,
                &Field::new("v", DataType::Binary, true),
                false,
                &frozen,
            )
            .is_err()
        );
    }

    #[test]
    fn mismatched_commit_proof_is_a_committed_finalization_failure() {
        let wrong_snapshot =
            crate::catalog::transaction::CommitProof::applied(Some(8)).with_table_uuid("table-a");
        assert!(matches!(
            eager_proof_finalization(&wrong_snapshot, 7, "table-a"),
            Some(novarocks_connector_api::connector::ExternalMutationFinalization::Failed(_))
        ));
        let wrong_uuid =
            crate::catalog::transaction::CommitProof::applied(Some(7)).with_table_uuid("table-b");
        assert!(matches!(
            eager_proof_finalization(&wrong_uuid, 7, "table-a"),
            Some(novarocks_connector_api::connector::ExternalMutationFinalization::Failed(_))
        ));
        let exact =
            crate::catalog::transaction::CommitProof::applied(Some(7)).with_table_uuid("table-a");
        assert!(eager_proof_finalization(&exact, 7, "table-a").is_none());
    }

    #[test]
    fn supplied_ndv_property_must_match_theta_body_estimate() {
        let exact = BTreeMap::from([(crate::stats_loader::NDV_PROPERTY.to_string(), "7".into())]);
        validate_theta_properties(&exact, 7.0).expect("exact NDV");
        validate_theta_properties(&exact, 7.9).expect("truncated estimate NDV");
        for rendered in ["7.9", " 7", "7 "] {
            let invalid = BTreeMap::from([(
                crate::stats_loader::NDV_PROPERTY.to_string(),
                rendered.into(),
            )]);
            assert!(validate_theta_properties(&invalid, 7.9).is_err());
        }

        let mismatched =
            BTreeMap::from([(crate::stats_loader::NDV_PROPERTY.to_string(), "8".into())]);
        assert!(validate_theta_properties(&mismatched, 7.0).is_err());

        let non_numeric = BTreeMap::from([(
            crate::stats_loader::NDV_PROPERTY.to_string(),
            "seven".into(),
        )]);
        assert!(validate_theta_properties(&non_numeric, 7.0).is_err());
    }
}

#[cfg(test)]
mod eager_attempt_io_tests {
    use std::collections::HashMap;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    use async_trait::async_trait;
    use serde::{Deserialize, Serialize};

    use super::*;
    use crate::catalog::publication_send::{
        CatalogSendCompletion, PreparedCatalogSend, PreparedPublication,
    };
    use crate::catalog::transaction::CommitProof;
    use crate::commit::attempt::observation::{
        CatalogSendEvidence, ProtocolObservation, PublicationJournal,
    };
    use crate::iceberg::TableIdent;
    use crate::iceberg::io::{
        FileIO, FileIOBuilder, FileMetadata, FileRead, FileWrite, InputFile, MemoryStorage,
        OutputFile, Storage, StorageConfig, StorageFactory,
    };
    use crate::iceberg::spec::{
        DataContentType, DataFileFormat, FormatVersion, NestedField, PartitionSpec, PrimitiveType,
        Schema, SortOrder, Struct, TableMetadataBuilder, Type,
    };

    const DATA_PATH: &str = "memory://warehouse/db/t/data/already-written.parquet";

    #[derive(Debug, Default)]
    struct IoTrace {
        data_input_opens: AtomicUsize,
        data_exists_calls: AtomicUsize,
        data_metadata_calls: AtomicUsize,
        data_read_calls: AtomicUsize,
        data_reader_calls: AtomicUsize,
        data_read_bytes: AtomicU64,
        puffin_input_opens: AtomicUsize,
        puffin_output_opens: AtomicUsize,
        puffin_metadata_calls: AtomicUsize,
        puffin_read_calls: AtomicUsize,
        puffin_read_bytes: AtomicU64,
        puffin_write_calls: AtomicUsize,
        puffin_write_bytes: AtomicU64,
        written_paths: Mutex<Vec<String>>,
    }

    impl IoTrace {
        fn is_data(&self, path: &str) -> bool {
            path == DATA_PATH
        }

        fn is_puffin(&self, path: &str) -> bool {
            path.ends_with(".puffin")
        }

        fn observe_write(&self, path: &str) {
            self.written_paths
                .lock()
                .expect("I/O trace lock")
                .push(path.to_string());
        }

        fn assert_data_was_not_reopened(&self) {
            assert_eq!(self.data_input_opens.load(Ordering::SeqCst), 0);
            assert_eq!(self.data_exists_calls.load(Ordering::SeqCst), 0);
            assert_eq!(self.data_metadata_calls.load(Ordering::SeqCst), 0);
            assert_eq!(self.data_read_calls.load(Ordering::SeqCst), 0);
            assert_eq!(self.data_reader_calls.load(Ordering::SeqCst), 0);
            assert_eq!(self.data_read_bytes.load(Ordering::SeqCst), 0);
        }

        fn attempt_derivative_counts(&self) -> (usize, usize) {
            let paths = self.written_paths.lock().expect("I/O trace lock");
            (
                paths.iter().filter(|path| path.ends_with(".avro")).count(),
                paths
                    .iter()
                    .filter(|path| path.ends_with(".puffin"))
                    .count(),
            )
        }

        fn publication_observation(&self) -> serde_json::Value {
            serde_json::json!({
                "record": "iceberg_publication_io",
                "schema_version": 1,
                "scope": "one_eager_collect_on_write_attempt",
                "observations": {
                    "puffin_write_calls": observed(
                        self.puffin_write_calls.load(Ordering::SeqCst),
                        "iceberg.counting_file_io.FileWrite.write",
                    ),
                    "puffin_write_bytes": observed(
                        self.puffin_write_bytes.load(Ordering::SeqCst),
                        "iceberg.counting_file_io.FileWrite.write.bytes",
                    ),
                    "puffin_read_calls": observed(
                        self.puffin_read_calls.load(Ordering::SeqCst),
                        "iceberg.counting_file_io.FileRead.read",
                    ),
                    "puffin_read_bytes": observed(
                        self.puffin_read_bytes.load(Ordering::SeqCst),
                        "iceberg.counting_file_io.FileRead.read.bytes",
                    ),
                    "puffin_metadata_calls": observed(
                        self.puffin_metadata_calls.load(Ordering::SeqCst),
                        "iceberg.counting_file_io.Storage.metadata",
                    ),
                    "puffin_input_opens": observed(
                        self.puffin_input_opens.load(Ordering::SeqCst),
                        "iceberg.counting_file_io.Storage.new_input",
                    ),
                    "puffin_output_opens": observed(
                        self.puffin_output_opens.load(Ordering::SeqCst),
                        "iceberg.counting_file_io.Storage.new_output",
                    ),
                    "data_input_opens": observed(
                        self.data_input_opens.load(Ordering::SeqCst),
                        "iceberg.counting_file_io.Storage.new_input[data_file]",
                    ),
                    "data_exists_calls": observed(
                        self.data_exists_calls.load(Ordering::SeqCst),
                        "iceberg.counting_file_io.Storage.exists[data_file]",
                    ),
                    "data_metadata_calls": observed(
                        self.data_metadata_calls.load(Ordering::SeqCst),
                        "iceberg.counting_file_io.Storage.metadata[data_file]",
                    ),
                    "data_read_calls": observed(
                        self.data_read_calls.load(Ordering::SeqCst),
                        "iceberg.counting_file_io.Storage.read_or_FileRead.read[data_file]",
                    ),
                    "data_reader_calls": observed(
                        self.data_reader_calls.load(Ordering::SeqCst),
                        "iceberg.counting_file_io.Storage.reader[data_file]",
                    ),
                    "data_read_bytes": observed(
                        self.data_read_bytes.load(Ordering::SeqCst),
                        "iceberg.counting_file_io.read_bytes[data_file]",
                    ),
                },
            })
        }
    }

    fn observed(value: impl Serialize, source: &'static str) -> serde_json::Value {
        serde_json::json!({"value": value, "source": source, "observed": true})
    }

    struct CountingFileRead {
        inner: Box<dyn FileRead>,
        trace: Arc<IoTrace>,
        path: String,
    }

    #[async_trait]
    impl FileRead for CountingFileRead {
        async fn read(&self, range: std::ops::Range<u64>) -> crate::iceberg::Result<Bytes> {
            let bytes = self.inner.read(range).await?;
            if self.trace.is_data(&self.path) {
                self.trace.data_read_calls.fetch_add(1, Ordering::SeqCst);
                self.trace
                    .data_read_bytes
                    .fetch_add(bytes.len() as u64, Ordering::SeqCst);
            }
            if self.trace.is_puffin(&self.path) {
                self.trace.puffin_read_calls.fetch_add(1, Ordering::SeqCst);
                self.trace
                    .puffin_read_bytes
                    .fetch_add(bytes.len() as u64, Ordering::SeqCst);
            }
            Ok(bytes)
        }
    }

    struct CountingFileWrite {
        inner: Box<dyn FileWrite>,
        trace: Arc<IoTrace>,
        path: String,
    }

    #[async_trait]
    impl FileWrite for CountingFileWrite {
        async fn write(&mut self, bytes: Bytes) -> crate::iceberg::Result<()> {
            let len = bytes.len() as u64;
            self.inner.write(bytes).await?;
            if self.trace.is_puffin(&self.path) {
                self.trace.puffin_write_calls.fetch_add(1, Ordering::SeqCst);
                self.trace
                    .puffin_write_bytes
                    .fetch_add(len, Ordering::SeqCst);
            }
            Ok(())
        }

        async fn close(&mut self) -> crate::iceberg::Result<crate::iceberg::io::FileMetadata> {
            self.inner.close().await
        }
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    struct CountingStorage {
        inner: MemoryStorage,
        #[serde(skip, default)]
        trace: Arc<IoTrace>,
    }

    #[typetag::serde(name = "ncp8-counting-memory-storage")]
    #[async_trait]
    impl Storage for CountingStorage {
        async fn exists(&self, path: &str) -> crate::iceberg::Result<bool> {
            if self.trace.is_data(path) {
                self.trace.data_exists_calls.fetch_add(1, Ordering::SeqCst);
            }
            self.inner.exists(path).await
        }

        async fn metadata(&self, path: &str) -> crate::iceberg::Result<FileMetadata> {
            if self.trace.is_data(path) {
                self.trace
                    .data_metadata_calls
                    .fetch_add(1, Ordering::SeqCst);
            }
            if self.trace.is_puffin(path) {
                self.trace
                    .puffin_metadata_calls
                    .fetch_add(1, Ordering::SeqCst);
            }
            self.inner.metadata(path).await
        }

        async fn read(&self, path: &str) -> crate::iceberg::Result<Bytes> {
            let bytes = self.inner.read(path).await?;
            if self.trace.is_data(path) {
                self.trace.data_read_calls.fetch_add(1, Ordering::SeqCst);
                self.trace
                    .data_read_bytes
                    .fetch_add(bytes.len() as u64, Ordering::SeqCst);
            }
            if self.trace.is_puffin(path) {
                self.trace.puffin_read_calls.fetch_add(1, Ordering::SeqCst);
                self.trace
                    .puffin_read_bytes
                    .fetch_add(bytes.len() as u64, Ordering::SeqCst);
            }
            Ok(bytes)
        }

        async fn reader(&self, path: &str) -> crate::iceberg::Result<Box<dyn FileRead>> {
            if self.trace.is_data(path) {
                self.trace.data_reader_calls.fetch_add(1, Ordering::SeqCst);
            }
            Ok(Box::new(CountingFileRead {
                inner: self.inner.reader(path).await?,
                trace: Arc::clone(&self.trace),
                path: path.to_string(),
            }))
        }

        async fn write(&self, path: &str, bytes: Bytes) -> crate::iceberg::Result<()> {
            let len = bytes.len() as u64;
            self.trace.observe_write(path);
            self.inner.write(path, bytes).await?;
            if self.trace.is_puffin(path) {
                self.trace.puffin_write_calls.fetch_add(1, Ordering::SeqCst);
                self.trace
                    .puffin_write_bytes
                    .fetch_add(len, Ordering::SeqCst);
            }
            Ok(())
        }

        async fn writer(&self, path: &str) -> crate::iceberg::Result<Box<dyn FileWrite>> {
            self.trace.observe_write(path);
            Ok(Box::new(CountingFileWrite {
                inner: self.inner.writer(path).await?,
                trace: Arc::clone(&self.trace),
                path: path.to_string(),
            }))
        }

        async fn delete(&self, path: &str) -> crate::iceberg::Result<()> {
            self.inner.delete(path).await
        }

        async fn delete_stream(
            &self,
            mut paths: futures::stream::BoxStream<'static, String>,
        ) -> crate::iceberg::Result<()> {
            use futures::StreamExt;
            while let Some(path) = paths.next().await {
                self.delete(&path).await?;
            }
            Ok(())
        }

        async fn delete_prefix(&self, path: &str) -> crate::iceberg::Result<()> {
            self.inner.delete_prefix(path).await
        }

        fn new_input(&self, path: &str) -> crate::iceberg::Result<InputFile> {
            if self.trace.is_data(path) {
                self.trace.data_input_opens.fetch_add(1, Ordering::SeqCst);
            }
            if self.trace.is_puffin(path) {
                self.trace.puffin_input_opens.fetch_add(1, Ordering::SeqCst);
            }
            Ok(InputFile::new(Arc::new(self.clone()), path.to_string()))
        }

        fn new_output(&self, path: &str) -> crate::iceberg::Result<OutputFile> {
            if self.trace.is_puffin(path) {
                self.trace
                    .puffin_output_opens
                    .fetch_add(1, Ordering::SeqCst);
            }
            Ok(OutputFile::new(Arc::new(self.clone()), path.to_string()))
        }
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    struct CountingStorageFactory {
        inner: MemoryStorage,
        #[serde(skip, default)]
        trace: Arc<IoTrace>,
    }

    #[typetag::serde(name = "ncp8-counting-memory-storage-factory")]
    impl StorageFactory for CountingStorageFactory {
        fn build(&self, _config: &StorageConfig) -> crate::iceberg::Result<Arc<dyn Storage>> {
            Ok(Arc::new(CountingStorage {
                inner: self.inner.clone(),
                trace: Arc::clone(&self.trace),
            }))
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum SendBehavior {
        Conflict,
        Commit,
        LoseResponse,
    }

    #[derive(Debug)]
    struct CountingSend {
        behavior: SendBehavior,
        sends: AtomicUsize,
    }

    impl CountingSend {
        fn new(behavior: SendBehavior) -> Arc<Self> {
            Arc::new(Self {
                behavior,
                sends: AtomicUsize::new(0),
            })
        }
    }

    struct CountingMechanism {
        owner: Arc<CountingSend>,
        snapshot_id: Option<i64>,
    }
    #[async_trait]
    impl PreparedCatalogSend for CountingMechanism {
        async fn send_once(
            self: Box<Self>,
            _: crate::catalog::publication::EvidenceContext,
            handoff: crate::catalog::publication_send::CatalogHandoff,
        ) -> CatalogSendCompletion {
            handoff.authorize().unwrap();
            self.owner.sends.fetch_add(1, Ordering::SeqCst);
            let evidence = match self.owner.behavior {
                SendBehavior::Conflict => CatalogSendEvidence::Rejected {
                    failure: ConnectorMutationFailure::new(
                        ConnectorMutationFailureKind::Conflict,
                        "injected confirmed OCC rejection",
                    ),
                    observation: ProtocolObservation {
                        adapter: "test-eager",
                        stage: "rejected",
                        ..Default::default()
                    },
                },
                SendBehavior::Commit => CatalogSendEvidence::Applied {
                    proof: CommitProof::applied(self.snapshot_id),
                },
                SendBehavior::LoseResponse => CatalogSendEvidence::Unknown {
                    failure: ConnectorMutationFailure::new(
                        ConnectorMutationFailureKind::Unavailable,
                        "injected lost response",
                    ),
                    observation: ProtocolObservation {
                        adapter: "test-eager",
                        stage: "lost-response",
                        ..Default::default()
                    },
                },
            };
            CatalogSendCompletion::evidence(evidence)
        }
    }

    /// Owns the unissued capability, never a second mutation verdict. Repeated
    /// observation reads the original journal without another send.
    struct JournalFixture {
        journal: PublicationJournal<()>,
        request: Option<crate::commit::model::FrozenRequest>,
        send: Arc<CountingSend>,
    }
    impl JournalFixture {
        async fn commit(&mut self) -> CatalogOutcome<CommitProof> {
            let context = ConnectorRequestContext::try_new(
                std::time::Instant::now() + std::time::Duration::from_secs(30),
                novarocks_connector_api::connector::ConnectorStopOwner::new().view(),
                64 * 1024,
                1024 * 1024,
                novarocks_connector_types::testkit::statement_operation_identity(),
            )
            .unwrap();
            self.commit_with_context(&context).await
        }
        async fn commit_with_context(
            &mut self,
            context: &ConnectorRequestContext,
        ) -> CatalogOutcome<CommitProof> {
            let Some(request) = self.request.take() else {
                return self
                    .journal
                    .commit_outcome(self.journal.current_entry().unwrap());
            };
            let send = Arc::clone(&self.send);
            let entry = self
                .journal
                .publish_once(
                    context.clone(),
                    Default::default(),
                    move |descriptor, _, _| async move {
                        descriptor.validate_frozen(&request)?;
                        let snapshot_id = request.ref_snapshot_after("main");
                        Ok(PreparedPublication::Mutation {
                            binding: None,
                            send: Box::new(CountingMechanism {
                                owner: send,
                                snapshot_id,
                            }),
                        })
                    },
                )
                .await
                .unwrap();
            self.journal.commit_outcome(entry)
        }
    }

    struct Fixture {
        table: crate::iceberg::table::Table,
        reusable: ReusableEagerWriteInputs,
        original_body_address: usize,
        trace: Arc<IoTrace>,
    }

    async fn fixture() -> Fixture {
        let trace = Arc::new(IoTrace::default());
        let factory = Arc::new(CountingStorageFactory {
            inner: MemoryStorage::new(),
            trace: Arc::clone(&trace),
        });
        let file_io = FileIOBuilder::new(factory).build();
        let schema = Schema::builder()
            .with_fields(vec![Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .expect("schema");
        let metadata = TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "memory://warehouse/db/t".to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .expect("metadata builder")
        .build()
        .expect("metadata")
        .metadata;
        let sdk_runtime = crate::iceberg::Runtime::try_current().expect("test runtime");
        let table = crate::iceberg::table::Table::builder()
            .identifier(TableIdent::from_strs(["db", "t"]).expect("identifier"))
            .metadata(metadata)
            .file_io(file_io)
            .runtime(sdk_runtime.clone())
            .build()
            .expect("table");
        let body = Bytes::from_static(include_bytes!(
            "../../../../../../tests/datasketches-tck/fixtures/theta/rust_quickselect_n1000_ordered_v3.sk"
        ));
        let original_body_address = body.as_ptr() as usize;
        let statistics = normalized_theta_artifact(
            StatisticsArtifactIdentity::try_new(
                vec![1],
                crate::iceberg::puffin::APACHE_DATASKETCHES_THETA_V1,
            )
            .expect("statistics identity"),
            body,
        )
        .expect("statistics artifact");
        let file = WrittenFile {
            path: DATA_PATH.to_string(),
            format: DataFileFormat::Parquet,
            content: DataContentType::Data,
            partition_values: Struct::empty(),
            partition_spec_id: 0,
            record_count: 1_000,
            file_size_in_bytes: 8_192,
            split_offsets: Vec::new(),
            column_sizes: HashMap::new(),
            value_counts: HashMap::new(),
            null_value_counts: HashMap::new(),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::new(),
            upper_bounds: HashMap::new(),
            key_metadata: None,
            referenced_data_file: None,
            equality_ids: None,
            first_row_id: None,
            content_offset: None,
            content_size_in_bytes: None,
            cardinality: None,
        };
        Fixture {
            table,
            reusable: ReusableEagerWriteInputs::new(vec![file], vec![statistics]),
            original_body_address,
            trace,
        }
    }

    struct CountingArtifactWriter {
        io: FileIO,
        attempt: crate::commit::model::AttemptToken,
        ledger: Mutex<crate::commit::model::ArtifactLedger>,
        ordinal: AtomicUsize,
    }
    impl CountingArtifactWriter {
        fn new(io: FileIO, ordinal: u32) -> Self {
            let token = crate::commit::model::OperationToken::from_write(
                novarocks_connector_types::ConnectorWriteOperationId::from_bytes([19; 16]),
            );
            Self {
                io,
                attempt: crate::commit::model::AttemptToken::new(token, ordinal),
                ledger: Mutex::new(crate::commit::model::ArtifactLedger::new(token)),
                ordinal: AtomicUsize::new(0),
            }
        }
        async fn confirm_completed_outputs(&self) {
            let objects: Vec<_> = self
                .ledger
                .lock()
                .unwrap()
                .records()
                .map(|record| record.object.clone())
                .collect();
            for object in objects {
                assert!(self.io.exists(object.path()).await.unwrap());
                let mut ledger = self.ledger.lock().unwrap();
                let written = ledger.records().any(|record| {
                    record.object == object
                        && record.write_state == crate::commit::model::ArtifactWriteState::Written
                });
                if !written {
                    ledger.confirm_written_for_test(&object).unwrap();
                }
            }
        }
    }
    impl crate::commit::model::ArtifactWriter for CountingArtifactWriter {
        fn attempt_token(&self) -> crate::commit::model::AttemptToken {
            self.attempt
        }
        fn allocate(
            &self,
            kind: crate::commit::model::ArtifactKind,
        ) -> crate::iceberg::Result<crate::commit::model::ObjectIdentity> {
            let object = crate::commit::model::ObjectIdentity::new(format!(
                "memory://warehouse/db/t/metadata/{}-{}.{}",
                self.attempt.path_component(),
                self.ordinal.fetch_add(1, Ordering::SeqCst),
                kind.extension()
            ))?;
            self.ledger.lock().unwrap().register(
                crate::commit::model::ArtifactRecord::produced(
                    object.clone(),
                    self.attempt_token(),
                    kind,
                ),
            )?;
            Ok(object)
        }
        fn file_io(&self) -> &FileIO {
            &self.io
        }
        fn check_active(&self) -> crate::iceberg::Result<()> {
            Ok(())
        }
        fn snapshot_artifacts(
            &self,
            lists: &[crate::commit::model::ObjectIdentity],
            statistics: &[crate::commit::model::ObjectIdentity],
        ) -> crate::iceberg::Result<crate::commit::model::AttemptArtifacts> {
            self.ledger.lock().unwrap().snapshot_for_request(
                self.attempt_token(),
                lists,
                statistics,
            )
        }

        fn record_manifest(
            &self,
            object: &crate::commit::model::ObjectIdentity,
            added_paths: &[String],
            existing_paths: &[String],
            replaces: &[String],
        ) -> crate::iceberg::Result<()> {
            let mut ledger = self.ledger.lock().unwrap();
            // This callback follows the successful FileIO write in the fixture.
            let written = ledger.records().any(|record| {
                record.object == *object
                    && record.write_state == crate::commit::model::ArtifactWriteState::Written
            });
            if !written {
                ledger.confirm_written_for_test(object)?;
            }
            ledger.record_manifest(object, added_paths, existing_paths, replaces)
        }

        fn record_manifest_list(
            &self,
            object: &crate::commit::model::ObjectIdentity,
            snapshot_id: i64,
            paths: &[String],
        ) -> crate::iceberg::Result<()> {
            let mut ledger = self.ledger.lock().unwrap();
            // This callback follows the successful FileIO write in the fixture.
            let written = ledger.records().any(|record| {
                record.object == *object
                    && record.write_state == crate::commit::model::ArtifactWriteState::Written
            });
            if !written {
                ledger.confirm_written_for_test(object)?;
            }
            ledger.record_manifest_list(object, snapshot_id, paths)
        }
    }

    struct StagedAttempt {
        frontier: JournalFixture,
        snapshot_id: i64,
        manifest_paths: Vec<String>,
        puffin_path: String,
        body_address: usize,
    }

    async fn stage_attempt(
        fixture: &Fixture,
        attempt: u8,
        send: Arc<CountingSend>,
    ) -> StagedAttempt {
        use crate::commit::model::{
            AddedContent, FileChanges, OperationIntent, OperationIntentParts, RequestShape,
            TableTarget,
        };
        use crate::commit::staging::{StagingBase, StagingEngine};
        let table = fixture.table.clone();
        let writer = CountingArtifactWriter::new(table.file_io().clone(), u32::from(attempt));
        let intent = OperationIntent::new(OperationIntentParts {
            target: TableTarget {
                ident: table.identifier().clone(),
                uuid: Some(table.metadata().uuid()),
            },
            target_ref: "main".to_string(),
            start: None,
            changes: FileChanges {
                added: fixture
                    .reusable
                    .files
                    .iter()
                    .map(|file| {
                        AddedContent::new_logical_data(
                            crate::commit::data_file::from_written_file(file).unwrap(),
                            file.partition_spec_id,
                        )
                        .unwrap()
                    })
                    .collect(),
                removed: vec![],
            },
            dependencies: vec![crate::commit::model::Dependency::NoRead],
            protocol: crate::commit::model::CommitProtocol::Legacy,
            shape: RequestShape::SnapshotProducing,
            summary: BTreeMap::new(),
            token: writer.attempt.operation(),
        })
        .unwrap();
        let mut engine = StagingEngine::begin(
            StagingBase::Existing {
                metadata: table.metadata().clone(),
                metadata_location: "memory://warehouse/db/t/metadata/initial.metadata.json".into(),
            },
            &intent,
            &writer,
        )
        .unwrap();
        engine
            .stage(&crate::commit::fast_append::FastAppendPreparer)
            .await
            .unwrap();
        let staged_metadata = engine.metadata().clone();
        let snapshot_id = staged_metadata
            .snapshot_for_ref("main")
            .unwrap()
            .snapshot_id();
        let artifacts = artifacts_for_staged_snapshot(
            &table,
            &staged_metadata,
            "main",
            CommitOpKind::FastAppend,
            fixture.reusable.statistics_for_attempt(),
        )
        .await
        .unwrap();
        assert_eq!(artifacts.len(), 1);
        let body_address = artifacts[0].body().as_ptr() as usize;
        let statistics_file = crate::stats_assembler::write_puffin_artifacts_allocated(
            &writer,
            snapshot_id,
            staged_metadata.last_sequence_number(),
            &artifacts,
        )
        .await
        .unwrap()
        .unwrap();
        let puffin_path = statistics_file.statistics_path.clone();
        engine
            .stage(&crate::commit::statistics::StatisticsPreparer {
                statistics: statistics_file,
            })
            .await
            .unwrap();
        writer.confirm_completed_outputs().await;
        let commit = engine.freeze().unwrap();
        let manifest_paths = writer
            .ledger
            .lock()
            .unwrap()
            .records()
            .filter(|record| record.object.path().ends_with(".avro"))
            .map(|record| record.object.path().to_string())
            .collect();
        let token = commit.artifacts().attempt().operation();
        let journal = PublicationJournal::new(token);
        let evidence = ExternalMutationEvidence::try_new(
            2,
            ConnectorInstanceDescriptor {
                provider_id: novarocks_connector_types::ConnectorProviderId::parse("iceberg")
                    .unwrap(),
                instance_id: novarocks_connector_types::ConnectorInstanceId::parse(
                    "eager-io-fixture",
                )
                .unwrap(),
            },
            ProviderBindingEpoch::from_bytes([4; 16]),
            ConnectorMutationOperationId::from_bytes(token.to_bytes()),
            "eager_io_fixture",
            Bytes::from_static(b"{}"),
        )
        .unwrap();
        journal.record(evidence, (), &commit).unwrap();
        let frontier = JournalFixture {
            journal,
            request: Some(commit),
            send,
        };
        StagedAttempt {
            frontier,
            snapshot_id,
            manifest_paths,
            puffin_path,
            body_address,
        }
    }

    #[tokio::test]
    async fn conflict_fresh_attempt_reuses_data_and_computed_body_without_data_io() {
        let fixture = fixture().await;
        let conflict = CountingSend::new(SendBehavior::Conflict);
        let mut first = stage_attempt(&fixture, 1, Arc::clone(&conflict)).await;
        let first_outcome = first.frontier.commit().await;
        assert!(permits_fresh_eager_attempt(&first_outcome, 0, 3, false));
        assert!(
            !permits_fresh_eager_attempt(&first_outcome, 0, 3, true),
            "a publication bound to its original base must not stage a fresh eager attempt"
        );
        assert_eq!(conflict.sends.load(Ordering::SeqCst), 1);

        let committed = CountingSend::new(SendBehavior::Commit);
        let mut fresh = stage_attempt(&fixture, 2, Arc::clone(&committed)).await;
        let fresh_outcome = fresh.frontier.commit().await;
        assert!(matches!(
            fresh_outcome,
            CatalogOutcome::KnownCommitted { .. }
        ));
        assert_eq!(committed.sends.load(Ordering::SeqCst), 1);

        assert_ne!(first.snapshot_id, fresh.snapshot_id);
        assert_ne!(first.manifest_paths, fresh.manifest_paths);
        assert_ne!(first.puffin_path, fresh.puffin_path);
        assert_eq!(first.body_address, fixture.original_body_address);
        assert_eq!(fresh.body_address, fixture.original_body_address);
        fixture.trace.assert_data_was_not_reopened();
        let (manifest_writes, puffin_writes) = fixture.trace.attempt_derivative_counts();
        assert!(
            manifest_writes >= 4,
            "each attempt must rebuild manifest metadata"
        );
        assert_eq!(
            puffin_writes, 2,
            "each attempt must rebuild one Puffin file"
        );
    }

    #[tokio::test]
    async fn elapsed_deadline_after_eager_stage_vetoes_catalog_send() {
        let fixture = fixture().await;
        let send = CountingSend::new(SendBehavior::Commit);
        let mut attempt = stage_attempt(&fixture, 9, Arc::clone(&send)).await;
        assert!(
            fixture
                .table
                .file_io()
                .exists(&attempt.puffin_path)
                .await
                .expect("inspect staged Puffin"),
            "the test must cross manifest and Puffin staging before the send gate"
        );
        let context = ConnectorRequestContext::try_new(
            std::time::Instant::now() - std::time::Duration::from_millis(1),
            novarocks_connector_api::connector::ConnectorStopOwner::new().view(),
            64 * 1024,
            1024 * 1024,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .expect("expired context");

        let outcome = attempt.frontier.commit_with_context(&context).await;
        assert!(
            matches!(outcome,CatalogOutcome::KnownUncommitted{ref failure}
            if failure.kind()==ConnectorMutationFailureKind::DeadlineExceeded),
            "{outcome:?}"
        );
        assert_eq!(send.sends.load(Ordering::SeqCst), 0);
        assert!(matches!(
            attempt
                .frontier
                .journal
                .commit_outcome(attempt.frontier.journal.current_entry().unwrap()),
            CatalogOutcome::KnownUncommitted { .. }
        ));

        fixture
            .table
            .file_io()
            .delete(&attempt.puffin_path)
            .await
            .expect("clean test Puffin");
        assert!(
            !fixture
                .table
                .file_io()
                .exists(&attempt.puffin_path)
                .await
                .unwrap()
        );
        for path in &attempt.manifest_paths {
            fixture.table.file_io().delete(path).await.unwrap();
            assert!(!fixture.table.file_io().exists(path).await.unwrap());
        }
    }

    #[tokio::test]
    async fn ac32_publication_observability_report_has_real_puffin_io_and_no_data_reread() {
        let fixture = fixture().await;
        let committed = CountingSend::new(SendBehavior::Commit);
        let mut attempt = stage_attempt(&fixture, 8, Arc::clone(&committed)).await;
        let outcome = attempt.frontier.commit().await;
        assert!(matches!(outcome, CatalogOutcome::KnownCommitted { .. }));
        assert_eq!(committed.sends.load(Ordering::SeqCst), 1);
        fixture.trace.assert_data_was_not_reopened();
        assert!(
            fixture.trace.puffin_write_calls.load(Ordering::SeqCst) > 0,
            "the publication observer must see actual Puffin writes"
        );
        assert!(
            fixture.trace.puffin_write_bytes.load(Ordering::SeqCst) > 0,
            "the publication observer must see actual Puffin write bytes"
        );
        assert!(
            fixture.trace.puffin_read_calls.load(Ordering::SeqCst) > 0,
            "the publication observer must see the Puffin sizing read"
        );
        assert!(
            fixture.trace.puffin_read_bytes.load(Ordering::SeqCst) > 0,
            "the publication observer must see actual Puffin read bytes"
        );
        println!(
            "NCP8_AC32_ICEBERG_IO={}",
            fixture.trace.publication_observation()
        );
    }

    #[tokio::test]
    async fn commit_unknown_never_stages_or_sends_a_fresh_attempt() {
        use novarocks_failure_types::FailureProjection;
        use novarocks_failure_types::connector_reason::ICEBERG_COMMIT_STATE_UNKNOWN;

        let fixture = fixture().await;
        let lost = CountingSend::new(SendBehavior::LoseResponse);
        let mut attempt = stage_attempt(&fixture, 7, Arc::clone(&lost)).await;
        let before_unknown = fixture.trace.attempt_derivative_counts();
        let outcome = attempt.frontier.commit().await;
        assert!(matches!(outcome, CatalogOutcome::CommitUnknown { .. }));
        assert!(!permits_fresh_eager_attempt(&outcome, 0, 3, false));

        let repeated = attempt.frontier.commit().await;
        assert!(matches!(repeated, CatalogOutcome::CommitUnknown { .. }));
        let journal = &attempt.frontier.journal;
        let entry = journal.current_entry().unwrap();
        let ExternalMutationOutcome::CommitUnknown {
            failure: original_failure,
            evidence: original_evidence,
        } = journal.catalog_entry_outcome(entry)
        else {
            panic!("the original send must have retained unknown evidence");
        };
        for error in [
            unavailable("catalog observation unavailable"),
            invalid("catalog observation returned the next table generation"),
            corrupt("catalog observation matched the marker twice"),
        ] {
            let ExternalMutationOutcome::CommitUnknown { failure, evidence } =
                failed_write_observation(
                    CommitOperation::Insert,
                    journal.catalog_entry_outcome(entry),
                    error.clone(),
                )
                .unwrap()
            else {
                panic!("an unusable observation must preserve the original unknown verdict");
            };
            assert_eq!(
                failure.failure_fact().reason(),
                ICEBERG_COMMIT_STATE_UNKNOWN
            );
            let connector = failure.connector_source().unwrap();
            let detail = connector.public_failure_detail().unwrap();
            assert!(
                detail.starts_with(
                    "Failed to commit the transaction during insert: [CommitUnknown] "
                )
            );
            assert!(detail.ends_with(error.message()));
            let send = std::error::Error::source(connector)
                .unwrap()
                .source()
                .unwrap()
                .source()
                .unwrap()
                .downcast_ref::<ConnectorMutationFailure>();
            assert_eq!(send, Some(&original_failure));
            assert_eq!(evidence, original_evidence);
            let (_, retained_entry) = PublicationJournal::<()>::from_evidence(&evidence)
                .unwrap()
                .unwrap();
            assert_eq!(retained_entry, entry);
            assert_eq!(
                failed_write_observation(
                    CommitOperation::Legacy,
                    journal.catalog_entry_outcome(entry),
                    error.clone(),
                )
                .unwrap_err(),
                error
            );
        }
        assert_eq!(lost.sends.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.trace.attempt_derivative_counts(), before_unknown);
        fixture.trace.assert_data_was_not_reopened();
    }
}

#[cfg(test)]
mod terminal_finalization_tests {
    use super::*;
    use crate::catalog::transaction::CommitProof;
    fn handle() -> IcebergWriteCommitSession {
        use crate::commit::write_stack::planning::{
            IcebergWriteSessionPlanInput, plan_write_session,
        };
        use crate::commit::write_stack::test_support::{data_branch_plan, table_facts};
        plan_write_session(
            IcebergWriteSessionId::new(),
            IcebergWriteSessionPlanInput {
                flavor: IcebergWriteFlavor::Append,
                purpose:
                    novarocks_connector_api::connector::ConnectorWriteAdmissionPurpose::OrdinaryDml,
                table: table_facts(),
                base_version_digest: None,
                staged_metadata: None,
                data: data_branch_plan(),
                deletes: Vec::new(),
            },
        )
        .unwrap()
        .0
    }
    #[tokio::test]
    async fn original_finalization_context_is_received_once_and_expiry_never_regrants() {
        use crate::catalog::publication::CatalogEvidencePolicy;
        use crate::commit::attempt::observation::{
            CatalogSendEvidence, MemoryCatalogSendBarrier, PublicationJournal,
        };
        use crate::commit::model::OperationToken;
        use novarocks_connector_api::connector::{ConnectorOperationControl, ConnectorStopOwner};
        let handle = handle();
        let token = OperationToken::from_write(
            novarocks_connector_types::ConnectorWriteOperationId::from_bytes(
                handle.session_id().to_bytes(),
            ),
        );
        let business_stop = ConnectorStopOwner::new();
        let context = ConnectorRequestContext::try_new(
            std::time::Instant::now() + std::time::Duration::from_secs(30),
            business_stop.view(),
            65536,
            262144,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        let runtime = tokio::runtime::Handle::current();
        let binding = crate::access_binding::IcebergReadBinding::new(
            None,
            novarocks_fs::FsAccessResolver::new(),
            Arc::new(novarocks_fs::TokioFileIoRuntime::new(runtime.clone())),
            novarocks_fs::TokioRefreshExecutor::shared(runtime.clone()),
            Arc::new(novarocks_fs::TokioFileIoSpawner::new(runtime.clone())),
        );
        let operation = crate::commit::operation::IcebergCommitOperation::new(
            token,
            handle.table().table_location(),
            binding,
            context.clone(),
            crate::resources::IcebergCatalogRuntime::new(runtime),
            crate::commit::operation::OperationLimits::default(),
        )
        .unwrap();
        let journal = PublicationJournal::new(token);
        handle
            .retain_publication(operation, journal.clone())
            .unwrap();
        let receipt =
            crate::write_codec::connector_write_receipt_with_partitioning(77, None, None).unwrap();
        let evidence = ExternalMutationEvidence::try_new(
            2,
            ConnectorInstanceDescriptor {
                provider_id: novarocks_connector_types::ConnectorProviderId::parse("iceberg")
                    .unwrap(),
                instance_id: novarocks_connector_types::ConnectorInstanceId::parse("terminal-test")
                    .unwrap(),
            },
            ProviderBindingEpoch::from_bytes([1; 16]),
            novarocks_connector_types::ConnectorMutationOperationId::from_bytes(token.to_bytes()),
            "write_session",
            bytes::Bytes::from_static(b"original finite-context fixture"),
        )
        .unwrap();
        let entry = journal
            .prepare_catalog(
                evidence,
                receipt.clone(),
                vec!["db.table".into()],
                b"same original publication".to_vec(),
                crate::commit::publication_descriptor::AttributionPlan::ObserveOnly,
                context.clone(),
            )
            .unwrap();
        assert!(handle.existing_finalization_context().unwrap().is_none());
        assert!(
            handle
                .finalization_context_for_entry(entry)
                .unwrap()
                .is_none()
        );
        // The actual journal refuses a context before positive send proof.
        assert!(
            receive_existing_finalization_context(
                &handle,
                &journal,
                entry,
                &context,
                CatalogEvidencePolicy::default()
            )
            .is_err()
        );
        assert!(
            handle
                .finalization_context_for_entry(entry)
                .unwrap()
                .is_none()
        );
        journal
            .claim_send()
            .unwrap()
            .begin_send(&context, &MemoryCatalogSendBarrier)
            .await
            .unwrap();
        journal.conclude_entry(
            entry,
            CatalogSendEvidence::Applied {
                proof: CommitProof::applied(Some(77)),
            },
        );
        let policy = CatalogEvidencePolicy {
            finalization: std::time::Duration::from_millis(100),
            ..Default::default()
        };
        let first =
            receive_existing_finalization_context(&handle, &journal, entry, &context, policy)
                .unwrap();
        let deadline = first.deadline();
        struct ReceivedFinalizationScope;
        let scope = first.request_scope_extension_or_insert_with(|| ReceivedFinalizationScope);
        business_stop.request_stop();
        assert!(context.is_cancelled());
        first.check_active().unwrap();
        let second = receive_existing_finalization_context(
            &handle,
            &journal,
            entry,
            &context,
            CatalogEvidencePolicy::default(),
        )
        .unwrap();
        assert_eq!(second.deadline(), deadline);
        assert!(!second.is_cancelled());
        assert!(Arc::ptr_eq(
            &scope,
            &second.request_scope_extension_or_insert_with(|| ReceivedFinalizationScope)
        ));
        handle
            .settle(IcebergWriteSessionState::KnownCommitted {
                needed: Arc::new(
                    novarocks_connector_api::connector::write_stack::ConnectorWriteNeededReady::new(
                        ExternalMutationEffect::Applied,
                        receipt,
                        ExternalMutationFinalization::Complete,
                    ),
                ),
            })
            .unwrap();
        assert_eq!(
            handle
                .existing_finalization_context()
                .unwrap()
                .unwrap()
                .deadline(),
            deadline
        );
        tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await;
        let refused = receive_existing_finalization_context(
            &handle,
            &journal,
            entry,
            &context,
            CatalogEvidencePolicy::default(),
        )
        .err()
        .expect("the same original finalization grant expired");
        assert_eq!(refused.kind(), ConnectorErrorKind::DeadlineExceeded);
        let observed = handle.existing_finalization_context().unwrap().unwrap();
        assert_eq!(observed.deadline(), deadline);
        assert!(Arc::ptr_eq(
            &scope,
            &observed.request_scope_extension_or_insert_with(|| ReceivedFinalizationScope)
        ));
        assert_eq!(
            observed
                .original_operation_control()
                .check_active()
                .unwrap_err()
                .kind(),
            ConnectorErrorKind::DeadlineExceeded
        );
        let failed = reconciled_known_committed_outcome(&handle, &journal, entry, 77, Err(refused));
        assert!(matches!(
            failed,
            ExternalMutationOutcome::KnownCommitted {
                effect: ExternalMutationEffect::Applied,
                finalization: ExternalMutationFinalization::Failed(_),
                ..
            }
        ));
        assert!(
            matches!(handle.state().unwrap(), IcebergWriteSessionState::KnownCommitted { needed } if needed.effect() == ExternalMutationEffect::Applied)
        );
    }

    #[test]
    fn finalization_context_getter_does_not_initialize_for_absent_noop_or_unknown() {
        for state in [
            IcebergWriteSessionState::Active,
            IcebergWriteSessionState::KnownCommitted {
                needed: Arc::new(
                    novarocks_connector_api::connector::write_stack::ConnectorWriteNeededReady::new(
                        ExternalMutationEffect::NoOp,
                        crate::write_codec::connector_write_receipt_with_partitioning(
                            77, None, None,
                        )
                        .unwrap(),
                        ExternalMutationFinalization::Complete,
                    ),
                ),
            },
            IcebergWriteSessionState::KnownCommitted {
                needed: Arc::new(
                    novarocks_connector_api::connector::write_stack::ConnectorWriteNeededReady::new(
                        ExternalMutationEffect::Applied,
                        crate::write_codec::connector_write_receipt_with_partitioning(
                            77, None, None,
                        )
                        .unwrap(),
                        ExternalMutationFinalization::Complete,
                    ),
                ),
            },
            IcebergWriteSessionState::CommitUnknown {
                message: "same unknown publication".into(),
                staging_dir: "same-stage".into(),
            },
        ] {
            let handle = handle();
            if !matches!(state, IcebergWriteSessionState::Active) {
                handle.settle(state).unwrap();
            }
            for _ in 0..2 {
                assert!(handle.existing_finalization_context().unwrap().is_none());
            }
            assert!(handle.retained_publication().unwrap().is_none());
        }
    }

    #[test]
    fn rejected_release_retains_partial_cleanup_verdict() {
        let handle = handle();
        let cleanup = ExternalMutationFinalization::Failed(failure(
            ConnectorMutationFailureKind::Unavailable,
            "owned object delete failed",
        ));
        handle.retain_finalization(cleanup.clone());
        handle
            .settle(IcebergWriteSessionState::KnownUncommitted {
                message: "validation failed".into(),
            })
            .unwrap();
        let descriptor = ConnectorInstanceDescriptor {
            provider_id: novarocks_connector_types::ConnectorProviderId::parse("iceberg").unwrap(),
            instance_id: novarocks_connector_types::ConnectorInstanceId::parse("terminal-test")
                .unwrap(),
        };
        let ConnectorWriteAbortOutcome::KnownUncommitted { cleanup: actual } =
            release_session_state(
                &descriptor,
                ProviderBindingEpoch::from_bytes([1; 16]),
                &handle,
            )
            .unwrap()
        else {
            panic!("uncommitted verdict lost")
        };
        assert_eq!(actual, cleanup);
    }
    #[test]
    fn committed_reconcile_keeps_previous_failure_and_adds_projection_failure() {
        let handle = handle();
        handle.retain_cleanup(ExternalMutationFinalization::Failed(failure(
            ConnectorMutationFailureKind::Unavailable,
            "old attempt cleanup failed",
        )));
        use crate::commit::attempt::observation::{
            CatalogSendEvidence, MemoryCatalogSendBarrier, PublicationJournal,
        };
        use crate::commit::model::OperationToken;
        let token = OperationToken::from_write(
            novarocks_connector_types::ConnectorWriteOperationId::from_bytes(
                handle.session_id().to_bytes(),
            ),
        );
        let journal = PublicationJournal::new(token);
        let context = ConnectorRequestContext::try_new(
            std::time::Instant::now() + std::time::Duration::from_secs(30),
            novarocks_connector_api::connector::ConnectorStopOwner::new().view(),
            65536,
            262144,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        let evidence = ExternalMutationEvidence::try_new(
            2,
            ConnectorInstanceDescriptor {
                provider_id: novarocks_connector_types::ConnectorProviderId::parse("iceberg")
                    .unwrap(),
                instance_id: novarocks_connector_types::ConnectorInstanceId::parse("terminal-test")
                    .unwrap(),
            },
            ProviderBindingEpoch::from_bytes([1; 16]),
            novarocks_connector_types::ConnectorMutationOperationId::from_bytes(token.to_bytes()),
            "write_session",
            bytes::Bytes::from_static(b"independent fixture request"),
        )
        .unwrap();
        let entry = journal
            .prepare_catalog(
                evidence,
                crate::write_codec::connector_write_receipt_with_partitioning(77, None, None)
                    .unwrap(),
                vec!["db.table".into()],
                b"frozen fixture publication".to_vec(),
                crate::commit::publication_descriptor::AttributionPlan::ObserveOnly,
                context.clone(),
            )
            .unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime
            .block_on(
                journal
                    .claim_send()
                    .unwrap()
                    .begin_send(&context, &MemoryCatalogSendBarrier),
            )
            .unwrap();
        journal.conclude_entry(
            entry,
            CatalogSendEvidence::Applied {
                proof: CommitProof::applied(Some(77)),
            },
        );
        let novarocks_connector_api::connector::write_stack::ConnectorWriteCleanupState::Observed(
            actual,
        ) = handle.terminal_cleanup()
        else {
            panic!("fixture previously recorded its actual cleanup failure");
        };
        journal.record_entry_cleanup(entry, actual);
        let ExternalMutationOutcome::KnownCommitted {
            finalization,
            cleanup,
            ..
        } = reconciled_known_committed_outcome(
            &handle,
            &journal,
            entry,
            77,
            Err(internal("row count reload failed")),
        )
        else {
            panic!("committed proof lost")
        };
        let ExternalMutationFinalization::Failed(error) = &finalization else {
            panic!("necessary row-count projection failure lost")
        };
        assert!(!error.message().contains("old attempt cleanup failed"));
        assert!(
            matches!(&cleanup, ExternalMutationFinalization::Failed(error) if error.message() == "old attempt cleanup failed")
        );
        assert_eq!(
            handle.terminal_cleanup(),
            novarocks_connector_api::connector::write_stack::ConnectorWriteCleanupState::Observed(
                cleanup
            )
        );
        assert!(error.message().contains("row count reload failed"));
        assert_eq!(handle.terminal_finalization(), finalization);
    }
    #[test]
    fn committed_release_borrows_the_original_effect_receipt_and_finalization() {
        for effect in [
            ExternalMutationEffect::Applied,
            ExternalMutationEffect::NoOp,
        ] {
            let handle = handle();
            let (receipt, finalization) = committed_write_receipt(
                77,
                None,
                None,
                None,
                ExternalMutationFinalization::Complete,
            );
            let needed = Arc::new(
                novarocks_connector_api::connector::write_stack::ConnectorWriteNeededReady::new(
                    effect,
                    receipt,
                    finalization,
                ),
            );
            handle
                .settle(IcebergWriteSessionState::KnownCommitted {
                    needed: Arc::clone(&needed),
                })
                .unwrap();
            let descriptor = ConnectorInstanceDescriptor {
                provider_id: novarocks_connector_types::ConnectorProviderId::parse("iceberg")
                    .unwrap(),
                instance_id: novarocks_connector_types::ConnectorInstanceId::parse("terminal-test")
                    .unwrap(),
            };
            for _ in 0..2 {
                let ConnectorWriteAbortOutcome::KnownCommitted {
                    needed: released, ..
                } = release_session_state(
                    &descriptor,
                    ProviderBindingEpoch::from_bytes([1; 16]),
                    &handle,
                )
                .unwrap()
                else {
                    panic!("committed fact erased");
                };
                assert!(Arc::ptr_eq(&needed, &released));
                assert_eq!(released.effect(), effect);
                assert!(std::ptr::eq(needed.receipt(), released.receipt()));
                assert_eq!(released.finalization(), needed.finalization());
                assert!(matches!(
                    handle.terminal_cleanup(),
                    novarocks_connector_api::connector::write_stack::ConnectorWriteCleanupState::Pending
                ));
            }
            handle.retain_cleanup(ExternalMutationFinalization::Complete);
            let ConnectorWriteAbortOutcome::KnownCommitted {
                needed: released,
                cleanup,
            } = release_session_state(
                &descriptor,
                ProviderBindingEpoch::from_bytes([1; 16]),
                &handle,
            )
            .unwrap()
            else {
                panic!("committed fact erased after GC report");
            };
            assert!(Arc::ptr_eq(&needed, &released));
            assert!(matches!(
                cleanup,
                novarocks_connector_api::connector::write_stack::ConnectorWriteCleanupState::Observed(
                    ExternalMutationFinalization::Complete
                )
            ));
            assert!(handle.begin_commit().is_err());
        }
    }

    #[test]
    fn committed_release_without_version_does_not_invent_snapshot_zero() {
        let handle = handle();
        let finalization = ExternalMutationFinalization::Failed(failure(
            ConnectorMutationFailureKind::Internal,
            "published version projection failed",
        ));
        handle.retain_finalization(finalization.clone());
        let cleanup = ExternalMutationFinalization::Failed(failure(
            ConnectorMutationFailureKind::Unavailable,
            "safe cleanup still pending",
        ));
        handle.retain_cleanup(cleanup.clone());
        handle
            .settle(IcebergWriteSessionState::KnownCommitted {
                needed: Arc::new(
                    novarocks_connector_api::connector::write_stack::ConnectorWriteNeededReady::new(
                        ExternalMutationEffect::Applied,
                        unprojected_committed_receipt(),
                        finalization.clone(),
                    ),
                ),
            })
            .unwrap();
        let descriptor = ConnectorInstanceDescriptor {
            provider_id: novarocks_connector_types::ConnectorProviderId::parse("iceberg").unwrap(),
            instance_id: novarocks_connector_types::ConnectorInstanceId::parse("terminal-test")
                .unwrap(),
        };
        let ConnectorWriteAbortOutcome::KnownCommitted {
            cleanup: actual_cleanup,
            needed,
        } = release_session_state(
            &descriptor,
            ProviderBindingEpoch::from_bytes([1; 16]),
            &handle,
        )
        .unwrap()
        else {
            panic!("committed proof lost")
        };
        assert!(needed.receipt().committed_version().is_none());
        assert_eq!(needed.effect(), ExternalMutationEffect::Applied);
        assert_eq!(needed.finalization(), &finalization);
        assert_eq!(
            actual_cleanup,
            novarocks_connector_api::connector::write_stack::ConnectorWriteCleanupState::Observed(
                cleanup
            )
        );
    }
}

#[cfg(test)]
mod variant_statistics_tests {
    use super::*;
    #[test]
    fn variant_bounds_explain_unsupported_writer_statistics() {
        let schema:crate::iceberg::spec::Schema=serde_json::from_value(serde_json::json!({"type":"struct","schema-id":42,"fields":[{"id":1,"name":"v","required":false,"type":"variant"}]})).unwrap();
        let metadata = crate::iceberg::spec::TableMetadataBuilder::new(
            schema,
            crate::iceberg::spec::PartitionSpec::unpartition_spec(),
            crate::iceberg::spec::SortOrder::unsorted_order(),
            "file:///tmp/variant-statistics".into(),
            crate::iceberg::spec::FormatVersion::V3,
            std::collections::HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let error = decode_bounds(&BTreeMap::from([(1, vec![0])]), &metadata).unwrap_err();
        assert!(error.message().contains("Variant statistics"));
        assert!(error.message().contains("Variant writes are unsupported"));
    }
}

fn write_control_future_bytes3<A, B, C, F>(_: fn(A, B, C) -> F) -> usize {
    std::mem::size_of::<F>()
}
fn write_control_future_bytes<A, B, F>(_: fn(A, B) -> F) -> usize {
    std::mem::size_of::<F>()
}

impl IcebergWriteSessionControl {
    async fn begin_write_original(
        &self,
        request: ConnectorWriteBeginRequest,
    ) -> Result<ConnectorWriteSessionPlan, ConnectorError> {
        self.begin_write_original_with_rewrite_scope(request, None)
            .await
    }

    async fn begin_write_original_with_rewrite_scope(
        &self,
        request: ConnectorWriteBeginRequest,
        rewrite_capture: Option<&novarocks_connector_api::connector::ConnectorOriginalResultScope>,
    ) -> Result<ConnectorWriteSessionPlan, ConnectorError> {
        validate_context(&request.context)?;
        let (handle, targets, statistics_metadata) = self
            .admit_async_with_rewrite_scope(&request, rewrite_capture)
            .await?;
        session_plan_from_targets(
            &self.adapter,
            handle,
            targets,
            Some(&statistics_metadata),
            Some(&request.context),
        )
    }

    async fn abort_write_original(
        &self,
        request: ConnectorWriteSessionAbortRequest<'_>,
    ) -> Result<ConnectorWriteAbortOutcome, ConnectorError> {
        let handle = self.adapter.commit_session(request.commit)?;
        let (mut outcome, received) = self.release_session(handle, request.production)?;
        if let (
            ConnectorWriteAbortProduction::CompleteReceived,
            Some(received),
            ConnectorWriteAbortOutcome::KnownUncommitted { cleanup },
        ) = (request.production, received, &mut outcome)
        {
            *cleanup = self
                .cleanup_received_or_failure(handle, received, &request.context)
                .await;
        }
        Ok(outcome)
    }

    async fn adjudicate_session_request_original(
        &self,
        request: ConnectorWriteSessionReconcileRequest<'_>,
    ) -> Result<ExternalMutationOutcome<ConnectorWriteReceipt>, ConnectorError> {
        let handle = self.adapter.commit_session(request.commit)?;
        self.adjudicate_session_async(handle, &request.evidence, &request.context)
            .await
    }

    async fn adjudicate_session_needed_original(
        &self,
        request: ConnectorWriteSessionReconcileRequest<'_>,
        receiving: &novarocks_connector_api::connector::write_stack::ConnectorWriteNeededReadyReceiving,
    ) -> Result<
        novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion,
        ConnectorError,
    > {
        let handle = self.adapter.commit_session(request.commit)?;
        let mut outcome = self
            .adjudicate_session_async(handle, &request.evidence, &request.context)
            .await;
        let cleanup = if let Ok(ExternalMutationOutcome::KnownCommitted {
            finalization,
            cleanup,
            ..
        }) = &mut outcome
        {
            handle.retain_finalization(finalization.clone());
            match handle.retained_publication() {
                Ok(original) => original,
                Err(error) => {
                    // The positive exact observation is already real. Failure
                    // to borrow its retained cleanup owner cannot undo it.
                    *cleanup = add_finalization_failure(cleanup.clone(), error.message());
                    handle.retain_cleanup(cleanup.clone());
                    None
                }
            }
        } else {
            None
        };
        let mut outcome = outcome.map(|outcome| retained_committed_completion(handle, outcome));
        if let Ok(novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::KnownCommitted { needed, cleanup: state }) = &mut outcome {
            if cleanup.is_some() { *state = novarocks_connector_api::connector::write_stack::ConnectorWriteCleanupState::Pending; }
            receiving.publish(Arc::clone(needed))?;
            if cleanup.is_some() { receiving.cleanup_permitted().await; }
        }
        if let Some((operation, journal)) = cleanup {
            self.complete_committed_cleanup(
                handle,
                &operation,
                &journal,
                &request.context,
                &mut outcome,
            )
            .await;
        }
        outcome
    }

    async fn finish_write_original(
        &self,
        request: ConnectorWriteFinishRequestRef<'_>,
    ) -> Result<ExternalMutationOutcome<ConnectorWriteReceipt>, ConnectorError> {
        self.finish_write_needed_original(request, None)
            .await?
            .into_legacy_outcome()
            .map_err(|_retained| {
                internal("write legacy projection requires actual cleanup observation")
            })
    }
    fn bind_finish_documents<'a>(
        handle: &IcebergWriteCommitSession,
        publication: &'a ConnectorWriteFinishPublication,
    ) -> Result<
        Option<&'a novarocks_connector_api::connector::KeyedPublicationIntent>,
        ConnectorError,
    > {
        match (handle.document_publication(), publication) {
            (Some(frozen), ConnectorWriteFinishPublication::KeyedDocuments(intent)) => {
                intent.validate_for(frozen.declaration())?;
                let records = crate::document_storage::keyed::record::publication_summary(intent)?;
                handle.bind_document_records(records)?;
                Ok(Some(intent))
            }
            (None, ConnectorWriteFinishPublication::KeyedDocuments(_)) => Err(invalid(
                "ordinary write cannot attach keyed publication records",
            )),
            (None, ConnectorWriteFinishPublication::None) => Ok(None),
            (Some(_), ConnectorWriteFinishPublication::None) => Err(invalid(
                "Iceberg document publication session requires its prepared documents",
            )),
        }
    }

    fn prepare_empty_finish(
        handle: &IcebergWriteCommitSession,
        request: &ConnectorWriteFinishRequestRef<'_>,
    ) -> Result<Option<Arc<ConnectorWriteNeededReady>>, ConnectorError> {
        if handle.empty_write_decision() != IcebergEmptyWriteDecision::SkipExternalCommit {
            return Ok(None);
        }
        Self::bind_finish_documents(handle, request.publication)?;
        validate_statistics_artifacts(handle, request.statistics)?;
        validate_context(request.context)?;
        if handle.flavor().is_artifact_row_delta() && request.row_count != 0 {
            return Err(corrupt("nonzero logical row delta produced no artifact"));
        }
        if handle.flavor() == IcebergWriteFlavor::Append && request.row_count != 0 {
            return Err(corrupt("nonzero insert produced no artifact"));
        }
        empty_write_needed(handle).map(Some)
    }

    pub(super) async fn finish_write_needed_original(
        &self,
        request: ConnectorWriteFinishRequestRef<'_>,
        needed_ready: Option<
            &novarocks_connector_api::connector::write_stack::ConnectorWriteNeededReadyReceiving,
        >,
    ) -> Result<ConnectorWritePublicationCompletion, ConnectorError> {
        let handle = self.adapter.commit_session(request.commit)?;
        #[cfg(novarocks_dev_controls)]
        let phase_started = std::time::Instant::now();
        let claim = handle.claim_finish(|| Self::prepare_empty_finish(handle, &request))?;
        let (mut received, empty_preflight_error) = match claim {
            ClaimedWriteFinish::EmptyNoOp(outcome) => {
                #[cfg(novarocks_dev_controls)]
                for phase in ["publication_enter", "publication_empty_exit"] {
                    emit_iceberg_write_phase_marker(
                        self.observation_slot.as_ref(),
                        request.context,
                        handle.session_id(),
                        0,
                        phase,
                        phase_started,
                    );
                }

                if let (
                    Some(receiving),
                    ConnectorWritePublicationCompletion::KnownCommitted { needed, .. },
                ) = (needed_ready, &outcome)
                {
                    receiving.publish(Arc::clone(needed))?;
                }
                return Ok(outcome);
            }
            ClaimedWriteFinish::Publish {
                received,
                empty_preflight_error,
            } => (received, empty_preflight_error),
        };
        let outcome = async {
            if let Some(error) = empty_preflight_error {
                return Err(error);
            }
            let document_publication = Self::bind_finish_documents(handle, request.publication)?;
            // Staged create only seals its received outputs. The staged target's
            // publication owns the single external effect.
            if handle.flavor() == IcebergWriteFlavor::StagedCreate {
                let statistics = if request.row_count == 0 && request.statistics.is_empty() {
                    Vec::new()
                } else {
                    validate_statistics_artifacts(handle, request.statistics)?
                };
                return self
                    .seal_staged_received_set(handle, &mut received, statistics, &request)
                    .map(ConnectorWritePublicationCompletion::from_outcome);
            }
            let statistics = validate_statistics_artifacts(handle, request.statistics)?;
            self.commit_received_set_async(
                handle,
                &mut received,
                &request,
                statistics,
                document_publication,
                needed_ready,
            )
            .await
        }
        .await;
        match outcome {
            Err(error) => self
                .reject_before_commit(handle, error, request.production, received, request.context)
                .await
                .map(ConnectorWritePublicationCompletion::from_outcome),
            outcome => {
                drop(received);
                if let (
                    Some(receiving),
                    Ok(ConnectorWritePublicationCompletion::KnownCommitted { needed, .. }),
                ) = (needed_ready, &outcome)
                    && receiving.observed().is_none()
                {
                    receiving.publish(Arc::clone(needed))?;
                }
                outcome
            }
        }
    }
}
