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

//! Materialized view storage preparation and publication.
//!
//! The public view owns the SQL and output declaration. The staged storage
//! table publishes its binding, interpretation, mapping and configuration
//! together before the public view can name it.
//!
//! The publish writes no data and initially carries no snapshot. Later slot
//! changes may leave an empty parent snapshot; a missing P remains a first
//! refresh witness only when both file totals are known zero.

use std::collections::BTreeMap;
use std::sync::Arc;

use novarocks_connector_api::connector::ConnectorOperationControl;
use novarocks_connector_api::connector::document_storage::{
    ConnectorDocumentManagementAdmission, ConnectorDocumentManagementAdmissionRequest,
    ConnectorDocumentManagementOperation, ConnectorDocumentPublicationSlotUpdate,
    ConnectorDocumentStorage,
};
use novarocks_connector_api::connector::{ConnectorControlPlanningPin, ConnectorRequestContext};
use novarocks_connector_types::{
    CatalogHandle, ConnectorExactSemanticRevision, ConnectorMutationOperationId,
    ConnectorTableIdentity, ConnectorTableObjectId, LakePublicationId,
};
use novarocks_mv::management::{EffectDisposition, ManagedMvTarget, StatementMutation};
use novarocks_mv::persistence::codec::InterpretationDocument;
use novarocks_mv::persistence::definition::MvAcceleratorSourceRevision;
use novarocks_mv::persistence::publication_facts::MvPublicationInputs;
use novarocks_mv::readiness::MvCurrentProjectionRequest;

#[path = "staged_create/create_original.rs"]
pub(crate) mod create_original;
pub(crate) mod public_definition;
pub(crate) mod reset_storage;

#[path = "staged_create/current_metadata_cpu.rs"]
mod current_metadata_cpu;
pub(crate) use current_metadata_cpu::{
    CaptureFailure, CurrentMetadataCapture, CurrentProjectionMetadataCpu,
    new_current_metadata_capture,
};

pub(crate) fn now_unix_millis() -> Result<u64, String> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| "system clock is before the Unix epoch".to_string())?;
    u64::try_from(now.as_millis()).map_err(|_| "system clock exceeds u64 milliseconds".to_string())
}

/// Borrowed services for one original Current projection; owns no request state.
pub(crate) struct CurrentProjectionServices<'a> {
    pub(crate) readiness: &'a crate::mv::domain::readiness::MvReadinessExecution,
    pub(crate) connector_control:
        &'a dyn novarocks_connector_api::connector::ConnectorControlResolver,
    pub(crate) metadata_cpu: &'a CurrentProjectionMetadataCpu,
    pub(crate) registration: &'a CurrentProjectionCapture,
}

/// Observe and install through the caller's original request view. The caller
/// keeps `registration` and this exact F in its stable Action/Management source;
/// a returned business result does not close the registration child.
pub(crate) async fn install_current_projection_async_in(
    services: CurrentProjectionServices<'_>,
    catalog: CatalogHandle,
    target: novarocks_mv::product::MvTarget,
    operation_id: uuid::Uuid,
    context: ConnectorRequestContext,
    public: Option<&novarocks_connector_types::ConnectorCurrentView>,
    expected: &ConnectorTableObjectId,
) -> Result<(), novarocks_mv::readiness::MvProjectionError> {
    let CurrentProjectionServices {
        readiness,
        connector_control,
        metadata_cpu,
        registration,
    } = services;
    let request = MvCurrentProjectionRequest::try_new(catalog, target, context)?;
    let source = OriginalManagedTargetCurrentSource {
        expected,
        connector_control,
        metadata_cpu,
        registration,
        public,
    };
    use novarocks_mv::readiness::MvKeyedProjectionInstallOutcome as Outcome;
    match readiness
        .observe_current_and_install(operation_id, request, &source)
        .await?
    {
        Outcome::Installed(_) | Outcome::Unchanged(_) | Outcome::Superseded => Ok(()),
        _ => Err(current_projection_conflict(
            "MV Current could not install the original target",
        )),
    }
}

pub(crate) fn keyed_request(
    lease: &ConnectorDocumentStorage,
    table: ConnectorTableIdentity,
    object: ConnectorTableObjectId,
    context: ConnectorRequestContext,
) -> novarocks_connector_api::connector::KeyedDocumentObservationRequest {
    novarocks_connector_api::connector::KeyedDocumentObservationRequest {
        owner: lease.owner().clone(),
        catalog_handle: lease.catalog_handle().clone(),
        target: table,
        object_id: object,
        context,
    }
}

fn validate_current_capture_target(
    table: &ConnectorTableIdentity,
    binding: &novarocks_connector_api::connector::ConnectorTableObjectBinding,
) -> Result<(), String> {
    if &binding.metadata.identity != table {
        return Err("MV provider bound a different target".into());
    }
    Ok(())
}

/// Compare object evidence before asking the Provider for any ancestors.
fn current_for_captured_view(
    lease: &ConnectorControlPlanningPin,
    binding: &novarocks_connector_api::connector::ConnectorTableObjectBinding,
    public: &novarocks_connector_types::ConnectorCurrentView,
    context: ConnectorRequestContext,
) -> Result<
    Option<novarocks_mv::persistence::keyed_documents::MvKeyedObservedCurrentDocuments>,
    novarocks_mv::readiness::MvProjectionError,
> {
    use crate::mv::domain::lake_rebuild::{current_from_storage_documents, named_document_view};
    let Some(view) = named_document_view(lease, &binding.metadata, context.clone())? else {
        return Ok(None);
    };
    if view.object_id != binding.object_id {
        return Err(current_projection_conflict(
            "MV Current differs from its captured object",
        ));
    }
    Ok(Some(current_from_storage_documents(
        lease,
        &binding.metadata,
        view,
        public,
        context,
    )?))
}

fn current_projection_conflict(
    message: impl Into<String>,
) -> novarocks_mv::readiness::MvProjectionError {
    novarocks_mv::readiness::MvProjectionError::new(
        novarocks_mv::readiness::MvProjectionErrorKind::SourceConflict,
        message,
    )
}
fn current_projection_connector(
    error: novarocks_connector_types::ConnectorError,
) -> novarocks_mv::readiness::MvProjectionError {
    novarocks_mv::readiness::MvProjectionError::from(
        novarocks_mv::persistence::documents::MvDocumentError::Connector(error),
    )
}
/// Owns the original read-only Current capture and any retained metadata CPU.
pub(crate) struct CurrentProjectionCapture {
    capture: Arc<CurrentMetadataCapture>,
    claimed: std::sync::atomic::AtomicBool,
}

impl CurrentProjectionCapture {
    pub(crate) fn new() -> Self {
        Self {
            capture: new_current_metadata_capture(),
            claimed: std::sync::atomic::AtomicBool::new(false),
        }
    }

    fn claim_current(&self) -> Result<(), novarocks_mv::readiness::MvProjectionError> {
        if self.claimed.swap(true, std::sync::atomic::Ordering::AcqRel) {
            return Err(current_projection_conflict(
                "MV Current original was already claimed",
            ));
        }
        Ok(())
    }

    pub(crate) fn local_health_failure(
        &self,
    ) -> Option<novarocks_query::api::StatementBackendHealthFailure> {
        self.capture.local_health_failure()
    }

    pub(crate) fn poll_progress(&self, cx: &mut std::task::Context<'_>) -> std::task::Poll<()> {
        self.capture.poll_progress(cx)
    }

    pub(crate) fn poll_capture_closed(
        &self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        let _ = self.capture.poll_progress(cx);
        self.capture.poll_closed(cx)
    }
}

struct OriginalManagedTargetCurrentSource<'a> {
    public: Option<&'a novarocks_connector_types::ConnectorCurrentView>,
    expected: &'a ConnectorTableObjectId,
    connector_control: &'a dyn novarocks_connector_api::connector::ConnectorControlResolver,
    metadata_cpu: &'a CurrentProjectionMetadataCpu,
    registration: &'a CurrentProjectionCapture,
}

#[async_trait::async_trait]
impl novarocks_mv::readiness::MvKeyedCurrentProjectionSource
    for OriginalManagedTargetCurrentSource<'_>
{
    async fn observe_current_keyed(
        &self,
        request: novarocks_mv::readiness::MvCurrentProjectionRequest,
    ) -> Result<
        novarocks_mv::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
        novarocks_mv::readiness::MvProjectionError,
    > {
        use novarocks_mv::readiness::{MvProjectionError, MvProjectionErrorKind};
        let conflict = |e: String| MvProjectionError::new(MvProjectionErrorKind::SourceConflict, e);
        self.registration.claim_current()?;
        let catalog = request
            .target()
            .catalog()
            .ok_or_else(|| conflict("MV target has no catalog".into()))?;
        let instance = novarocks_connector_types::ConnectorInstanceId::parse(catalog)
            .map_err(|error| conflict(error.to_string()))?;
        let lease = self
            .connector_control
            .acquire_current(&instance)
            .map_err(current_projection_connector)?;
        if lease
            .binding()
            .catalog_handle()
            .map_err(current_projection_connector)?
            != request.catalog()
        {
            return Err(conflict(
                "MV catalog generation changed before Current observation".into(),
            ));
        }
        let table = ConnectorTableIdentity {
            instance_id: instance,
            namespace: request.target().namespace().into(),
            table: request.target().name().into(),
        };
        let binding = self
            .registration
            .capture
            .capture(
                &lease,
                self.metadata_cpu,
                novarocks_connector_api::connector::ConnectorTableObjectCaptureRequest {
                    table: table.clone(),
                    resolution: novarocks_connector_api::connector::ConnectorTableResolution::StrictBaseTable,
                    selector: novarocks_connector_types::ConnectorTableObjectSelector::Current,
                    context: request.context().clone(),
                },
            )
            .await
            .map_err(current_metadata_cpu::CaptureFailure::into_projection)?;
        validate_current_capture_target(&table, &binding).map_err(conflict)?;
        if &binding.object_id != self.expected {
            return Err(current_projection_conflict(
                "MV Current storage was replaced",
            ));
        }
        let public = self
            .public
            .ok_or_else(|| conflict("MV Current lacks its observed public view".into()))?;
        let observed_public =
            crate::catalog_application::query_catalog::relation::observe_public_view(
                &lease,
                public.identity.clone(),
                request.context().clone(),
                None,
            )
            .await
            .map_err(current_projection_connector)?
            .filter(|actual| actual.version.uuid == public.version.uuid)
            .ok_or_else(|| conflict("MV public view disappeared or was replaced".into()))?;
        let observed = current_for_captured_view(
            &lease,
            &binding,
            &observed_public,
            request.context().clone(),
        )?
        .ok_or_else(|| conflict("CREATE storage has no managed MV root".into()))?;
        Ok(observed)
    }
}

/// One statement owns the original Provider admission and exact send.
pub(crate) struct AdmittedMvPublication {
    mutation: StatementMutation,
    admission: ConnectorDocumentManagementAdmission,
    managed_target: ManagedMvTarget,
    /// The original D/L generation is retained for this publication.
    source_revision: MvAcceleratorSourceRevision,
    /// Logical cardinality of that same admitted P, not physical file totals.
    previous_logical_rows: Option<u64>,
    interpretation: InterpretationDocument,
    versions: novarocks_mv::persistence::keyed_documents::MvKeyedVersions,
    public_view: novarocks_mv::persistence::keyed_documents::MvPublicViewObservation,
    repartitioned: bool,
    replacement: Option<novarocks_mv::persistence::keyed_documents::MvKeyedVersions>,
    partition_replace:
        Option<novarocks_connector_api::connector::read_stack::ConnectorMvTargetPartitionSelection>,
    configuration_slot_update: Option<ConnectorDocumentPublicationSlotUpdate>,
}

impl AdmittedMvPublication {
    pub(crate) fn bind_publication_target(
        &self,
        intent: novarocks_mv::publication::MvRefreshPublicationIntent,
    ) -> Result<novarocks_mv::publication::MvRefreshPublicationIntent, String> {
        intent.with_public_target(&self.public_view)
    }

    pub(crate) const fn admission(&self) -> &ConnectorDocumentManagementAdmission {
        &self.admission
    }

    pub(crate) fn root_binding(&self) -> novarocks_connector_api::connector::DocumentIdentity {
        self.versions.binding.identity()
    }

    pub(crate) const fn configuration_slot_update(
        &self,
    ) -> Option<&ConnectorDocumentPublicationSlotUpdate> {
        self.configuration_slot_update.as_ref()
    }

    /// Reobserve the same admitted target and D/L/P, plus the slot for a
    /// publication which changes configuration, through the original
    /// asynchronous provider authors. The caller retains this publication and
    /// its original future; no Current/StateStore authority is manufactured.
    pub(crate) async fn recheck_current_dependencies_async(
        &self,
        intent: &novarocks_mv::publication::MvRefreshPublicationIntent,
        planning_pin: &ConnectorControlPlanningPin,
        public: &novarocks_connector_types::ConnectorCurrentView,
        context: &ConnectorRequestContext,
        metadata_cpu: &CurrentProjectionMetadataCpu,
        registration: &CurrentProjectionCapture,
    ) -> Result<(), super::application::MvApplicationError> {
        use super::application::{MvApplicationError, MvApplicationErrorKind};
        use novarocks_connector_api::connector::{
            ConnectorTableObjectCaptureRequest, ConnectorTableResolution,
        };
        use novarocks_connector_types::ConnectorTableObjectSelector;
        let connector =
            |error| MvApplicationError::from_connector(MvApplicationErrorKind::Engine, error);
        let domain =
            |message: String| MvApplicationError::new(MvApplicationErrorKind::Engine, message);
        let context = context.clone().after_external_effect();
        let binding = registration
            .capture
            .capture(
                planning_pin,
                metadata_cpu,
                ConnectorTableObjectCaptureRequest {
                    table: self.source_revision.target.clone(),
                    resolution: ConnectorTableResolution::StrictBaseTable,
                    selector: ConnectorTableObjectSelector::Current,
                    context: context.clone(),
                },
            )
            .await
            .map_err(current_metadata_cpu::CaptureFailure::into_application)?;
        self.validate_current_dependency_binding(&binding)
            .map_err(domain)?;
        let document_lease = planning_pin
            .derive_document_storage_lease()
            .map_err(connector)?;
        let document_error = |error| {
            // The producer owns every Connector/Keyed failure fact. Pure
            // document validation remains a domain refusal without a source.
            let projection = novarocks_mv::readiness::MvProjectionError::from(error);
            let failure = domain(projection.to_string());
            match projection.original_failure() {
                Some(original) => failure.with_original_failure(original.clone()),
                None => failure,
            }
        };
        let documents = {
            let request = keyed_request(
                &document_lease,
                self.source_revision.target.clone(),
                binding.object_id,
                context,
            );
            crate::mv::domain::lake_rebuild::reread_view_storage(&document_lease, request, public)
                .await
                .map_err(document_error)?
        };
        self.validate_current_dependency_documents(&documents)
            .map_err(domain)?;
        if intent.target_object_id() != &self.source_revision.target_object_id {
            return Err(domain(
                "MV publication intent belongs to a different result table".into(),
            ));
        }
        let fixed = self.repartitioned
            || self.partition_replace.is_some()
            || intent.technique() != novarocks_mv::publication::MvRefreshPublicationTechnique::Full;
        check_publication_base(
            fixed,
            intent.expected_target_snapshot_id(),
            documents.view.current_snapshot,
        )?;
        if documents.view.current_snapshot == intent.expected_target_snapshot_id()
            && documents.publication_revision != self.source_revision.publication_revision
        {
            return Err(domain(
                "MV publication changed without advancing main".into(),
            ));
        }
        Ok(())
    }

    fn validate_current_dependency_binding(
        &self,
        binding: &novarocks_connector_api::connector::ConnectorTableObjectBinding,
    ) -> Result<(), String> {
        if binding.metadata.identity != self.source_revision.target
            || binding.object_id != self.source_revision.target_object_id
        {
            return Err("MV publication target changed after computation".to_string());
        }
        Ok(())
    }

    fn validate_current_dependency_documents(
        &self,
        documents: &novarocks_mv::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
    ) -> Result<(), String> {
        if documents.management_target != self.managed_target {
            return Err("MV publication target changed after computation".into());
        }
        if documents.versions.definition_revision() != self.source_revision.definition_revision
            || documents.versions.interpretation_revision()
                != self.source_revision.interpretation_revision
            || documents.versions.binding.identity() != self.versions.binding.identity()
            || documents.public_view != self.public_view
            || documents.configuration_revision != self.source_revision.configuration_revision
        {
            return Err(
                "MV definition, interpretation, binding or configuration changed after computation"
                    .into(),
            );
        }
        if let Some(update) = &self.configuration_slot_update {
            let Some(current) = documents.view.slots.get(update.name()) else {
                return Err("MV configuration slot disappeared after computation".into());
            };
            if current.value.digest(update.name(), current.writer) != update.expected_old() {
                return Err("MV configuration slot changed after computation".into());
            }
        }
        Ok(())
    }

    /// Take responsibility for this publication's commit.
    ///
    /// Called immediately before the provider call that commits, because that
    /// is the moment after which nobody can say the effect did not happen.
    /// Until then a failed statement leaves the target untouched and still
    /// admitting; afterwards every path must reach an explicit terminal.
    pub(crate) fn mark_send_possible(
        &mut self,
        publication_id: LakePublicationId,
    ) -> Result<(), String> {
        self.mutation
            .mark_send_possible(publication_id.to_bytes())
            .map_err(str::to_owned)
    }

    fn publication_binding(&self) -> &novarocks_mv::persistence::codec::BindingDocument {
        &self
            .replacement
            .as_ref()
            .unwrap_or(&self.versions)
            .binding_document
    }

    /// A managed repartition's provider preview supplies the exact opaque
    /// partition identities L will bind after the same-session target commit.
    /// The prior L remains the entrance dependency until that commit settles.
    pub(crate) fn set_repartition_partitioning(
        &mut self,
        preview: &novarocks_connector_api::connector::ConnectorManagedPartitionSpecPreview,
    ) -> Result<(), String> {
        use novarocks_mv::persistence::codec::TargetPartitionFieldBinding;
        use novarocks_mv::persistence::identity::PartitionSpecVersion;

        if self.repartitioned {
            return Err("MV repartition interpretation was already prepared".to_string());
        }
        self.interpretation.target.partition_spec_version =
            PartitionSpecVersion::try_new(preview.exact_partition_spec_version().to_vec())
                .map_err(|error| format!("bind MV repartition spec version: {error}"))?;
        self.interpretation.target.partition_fields = preview
            .exact_partition_fields()
            .iter()
            .map(TargetPartitionFieldBinding::try_from)
            .collect::<Result<_, _>>()?;
        self.repartitioned = true;
        Ok(())
    }

    pub(crate) fn replace_refresh_layout(
        &mut self,
        public_view: &novarocks_mv::persistence::keyed_documents::MvPublicViewObservation,
        replacement: novarocks_mv::persistence::keyed_documents::MvKeyedVersions,
        interpretation: InterpretationDocument,
    ) -> Result<(), String> {
        let admitted_binding = &self.versions.binding_document;
        let replacement_binding = &replacement.binding_document;
        let same_storage_generation = admitted_binding
            .view
            .as_ref()
            .zip(replacement_binding.view.as_ref())
            .is_some_and(|(admitted, replacement)| {
                admitted.reset_operation_id == replacement.reset_operation_id
                    && replacement.view_uuid == Some(public_view.version.uuid)
            });
        // Rebinding sources changes B's private definition revision. The
        // original public view observation instead proves which SQL was rebound.
        if self.replacement.is_some()
            || &self.public_view != public_view
            || !same_storage_generation
            || replacement_binding.digests().outputs != admitted_binding.digests().outputs
            || interpretation.target.object_id != self.interpretation.target.object_id
        {
            return Err(
                "MV rebuild layout does not belong to the admitted target and definition".into(),
            );
        }
        self.replacement = Some(replacement);
        self.interpretation = interpretation;
        Ok(())
    }

    /// Complete P from the pinned watermark and the target's post-write
    /// logical cardinality. A repartition publishes its new L in the same set.
    ///
    /// The set is built here rather than by the caller because P's two
    /// references are to the D and L this publication was admitted against,
    /// and those are exactly what this lease holds.
    pub(crate) fn publication_document_set(
        &self,
        publication_id: LakePublicationId,
        inputs: &MvPublicationInputs,
        logical_result_rows: Option<u64>,
        aggregate_state: Option<AggregatePublicationSnapshot>,
        refresh_start_ms: u64,
    ) -> Result<
        (
            novarocks_connector_api::connector::KeyedPublication,
            novarocks_connector_api::connector::ConnectorMvRefreshState,
        ),
        String,
    > {
        let base_versions = self.replacement.as_ref().unwrap_or(&self.versions);
        let versions = if self.repartitioned {
            base_versions
                .with_interpretation(&self.interpretation)
                .map_err(|error| error.to_string())?
        } else {
            base_versions.clone()
        };
        let public = &self.public_view;
        let versions = versions
            .for_view_publication(&self.interpretation, public, inputs)
            .map_err(|error| error.to_string())?;
        if self.replacement.is_none()
            && !self.repartitioned
            && (versions.definition_revision() != self.source_revision.definition_revision
                || versions.interpretation_revision()
                    != self.source_revision.interpretation_revision)
        {
            return Err("MV publication D/L identities changed after admission".into());
        }
        let refresh_state = inputs
            .refresh_state(
                &versions.binding_document,
                public.version.version_id,
                refresh_start_ms,
            )
            .map_err(|error| error.to_string())?;
        let publication = novarocks_mv::persistence::codec::keyed::KeyedPublicationDocument {
            publication_prepared_at_ms: refresh_start_ms,
            refresh_state: Some(refresh_state.clone()),
            publication_id: novarocks_mv::persistence::identity::PublicationIdentity::try_new(
                publication_id.to_bytes().to_vec(),
            )
            .map_err(|e| e.to_string())?,
            definition_revision: versions.definition_revision(),
            interpretation_revision: versions.interpretation_revision(),
            inputs: inputs.inputs().to_vec(),
            logical_result_rows,
            state_snapshot: aggregate_state.map(|state| state.snapshot_id),
        };
        let documents = novarocks_mv::persistence::keyed_documents::keyed_publication_document_set(
            &versions,
            &publication,
        )
        .map_err(|e| format!("encode MV publication record: {e}"))?;
        Ok((documents, refresh_state))
    }

    /// Close either the local admission or the possible publication with
    /// its actual outcome. A local refusal before registration owns no external effect.
    pub(crate) fn record_unknown_publication(
        mut self,
        publication_id: LakePublicationId,
        original: &novarocks_connector_api::connector::ExternalMutationEvidence,
        observation: Option<Arc<novarocks_connector_api::connector::KeyedWriteObservation>>,
    ) -> Result<(), String> {
        use novarocks_connector_api::connector::{CommitConclusion, UnknownCommitIdentity};
        if self.admission.operation_id().to_bytes() != publication_id.to_bytes()
            || self.managed_target.table().instance_id != original.descriptor().instance_id
            || observation.as_ref().is_some_and(|observed| {
                observed.publication_id != publication_id
                    || matches!(observed.conclusion, CommitConclusion::Committed(_))
                    || observed.evidence.preselected_snapshot <= 0
                    || !matches!(
                        &observed.evidence.identity,
                        UnknownCommitIdentity::SnapshotSend(send)
                            if send.operation_id == original.operation_id()
                                && &send.target == self.managed_target.object_id()
                                && !send.records.is_empty()
                    )
            })
        {
            return Err("MV publication evidence does not identify the original send".into());
        }
        self.mutation
            .finish(EffectDisposition::CommitUnknown)
            .map_err(str::to_owned)
    }

    pub(crate) fn record_terminal(mut self, disposition: EffectDisposition) -> Result<(), String> {
        self.mutation.finish(disposition).map_err(str::to_owned)
    }
}

/// One admitted data-producing publication.
///
/// A publication that writes rows knows its whole input watermark before it
/// runs, and only its result afterwards. Pairing the lease with the frozen
/// watermark keeps the two halves of P together from admission to commit, so
/// the commit point has nothing left to look up.
pub(crate) struct AdmittedMvDataPublication {
    publication: AdmittedMvPublication,
    inputs: MvPublicationInputs,
    refresh_start_ms: Option<u64>,
    aggregate_state: Option<AggregatePublicationSnapshot>,
    partition_removal: Option<novarocks_connector_api::connector::ConnectorMvPartitionRemoval>,
}

#[derive(Clone, Copy)]
pub(crate) struct AggregatePublicationSnapshot {
    pub(crate) snapshot_id: i64,
}

impl AdmittedMvDataPublication {
    pub(crate) fn bind_partition_replace(
        &mut self,
        removal: novarocks_connector_api::connector::ConnectorMvPartitionRemoval,
    ) -> Result<(), String> {
        if self.publication.interpretation.is_aggregate()
            || self.publication.partition_replace.is_some()
        {
            return Err("MV publication cannot bind this partition replacement scope".into());
        }
        self.publication.partition_replace = Some(removal.selection().clone());
        self.partition_removal = Some(removal);
        Ok(())
    }

    pub(crate) fn partition_replace(
        &self,
    ) -> Option<&novarocks_connector_api::connector::read_stack::ConnectorMvTargetPartitionSelection>
    {
        self.publication.partition_replace.as_ref()
    }

    pub(crate) fn partition_removal(
        &self,
    ) -> Option<&novarocks_connector_api::connector::ConnectorMvPartitionRemoval> {
        self.partition_removal.as_ref()
    }

    pub(crate) const fn previous_logical_rows(&self) -> Option<u64> {
        self.publication.previous_logical_rows
    }

    /// Freeze the watermark against the D this publication was admitted for.
    pub(crate) fn try_new(
        publication: AdmittedMvPublication,
        revision_by_occurrence: &BTreeMap<u32, ConnectorExactSemanticRevision>,
    ) -> Result<Self, String> {
        let inputs =
            MvPublicationInputs::freeze(publication.publication_binding(), revision_by_occurrence)?;
        Ok(Self {
            publication,
            inputs,
            refresh_start_ms: None,
            aggregate_state: None,
            partition_removal: None,
        })
    }

    pub(crate) fn bind_refresh_record_inputs(
        &mut self,
        start_ms: u64,
        view_sources: Vec<(
            novarocks_connector_api::connector::ConnectorMvSourceName,
            i32,
        )>,
    ) -> Result<(), String> {
        if self.refresh_start_ms.replace(start_ms).is_some() {
            return Err("MV write already carries its original refresh start".into());
        }
        self.inputs.set_view_sources(view_sources);
        Ok(())
    }

    pub(crate) fn bind_aggregate_snapshot(
        &mut self,
        state: AggregatePublicationSnapshot,
    ) -> Result<(), String> {
        if self
            .publication
            .publication_binding()
            .aggregate_state
            .is_none()
            || self.aggregate_state.is_some()
            || state.snapshot_id < 0
        {
            return Err("MV publication cannot bind this aggregate state snapshot".into());
        }
        self.aggregate_state = Some(state);
        Ok(())
    }

    /// Take responsibility for this publication's commit, immediately before
    /// the provider call that performs it.
    pub(crate) fn mark_send_possible(
        &mut self,
        publication_id: LakePublicationId,
    ) -> Result<(), String> {
        self.publication.mark_send_possible(publication_id)
    }

    pub(crate) async fn recheck_current_dependencies_async(
        &self,
        intent: &novarocks_mv::publication::MvRefreshPublicationIntent,
        planning_pin: &ConnectorControlPlanningPin,
        public: &novarocks_connector_types::ConnectorCurrentView,
        context: &ConnectorRequestContext,
        metadata_cpu: &CurrentProjectionMetadataCpu,
        registration: &CurrentProjectionCapture,
    ) -> Result<(), super::application::MvApplicationError> {
        self.publication
            .recheck_current_dependencies_async(
                intent,
                planning_pin,
                public,
                context,
                metadata_cpu,
                registration,
            )
            .await
    }

    /// The P-only document set this publication commits.
    pub(crate) fn publication_document_set(
        &self,
        publication_id: LakePublicationId,
        logical_result_rows: Option<u64>,
    ) -> Result<
        (
            novarocks_connector_api::connector::KeyedPublication,
            novarocks_connector_api::connector::ConnectorMvRefreshState,
        ),
        String,
    > {
        self.publication.publication_document_set(
            publication_id,
            &self.inputs,
            logical_result_rows,
            self.aggregate_state,
            self.refresh_start_ms
                .ok_or("MV write has no original refresh start")?,
        )
    }

    pub(crate) fn record_unknown_publication(
        self,
        publication_id: LakePublicationId,
        original: &novarocks_connector_api::connector::ExternalMutationEvidence,
        observation: Option<Arc<novarocks_connector_api::connector::KeyedWriteObservation>>,
    ) -> Result<(), String> {
        self.publication
            .record_unknown_publication(publication_id, original, observation)
    }

    pub(crate) fn record_terminal(self, disposition: EffectDisposition) -> Result<(), String> {
        self.publication.record_terminal(disposition)
    }
}

impl std::fmt::Debug for AdmittedMvDataPublication {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AdmittedMvDataPublication")
            .field("inputs", &self.inputs)
            .finish_non_exhaustive()
    }
}

/// The preparation Action owns this receiving slot before polling admission.
/// The Action retains the input, original request and exact refusal through actual exit.
pub(crate) struct MvPublicationAdmissionReceiving {
    input: std::sync::OnceLock<MvPublicationAdmissionInput>,
    document: std::sync::OnceLock<MvPublicationAdmissionDocument>,
    body: std::sync::Mutex<MvPublicationAdmissionBody>,
}

struct MvPublicationAdmissionInput {
    planning: ConnectorControlPlanningPin,
    projection: novarocks_mv::persistence::keyed_documents::StoredKeyedMvProjection,
    publication_id: LakePublicationId,
    context: ConnectorRequestContext,
}

struct MvPublicationAdmissionDocument {
    documents: ConnectorDocumentStorage,
    request: ConnectorDocumentManagementAdmissionRequest,
}

#[derive(Default)]
struct MvPublicationAdmissionBody {
    claimed: bool,
    prepared: Option<MvPublicationAdmissionParts>,
    result: Option<Result<AdmittedMvPublication, super::application::MvApplicationError>>,
    taken: bool,
}

struct MvPublicationAdmissionParts {
    managed_target: ManagedMvTarget,
    source_revision: MvAcceleratorSourceRevision,
    previous_logical_rows: Option<u64>,
    interpretation: InterpretationDocument,
    versions: novarocks_mv::persistence::keyed_documents::MvKeyedVersions,
    public_view: novarocks_mv::persistence::keyed_documents::MvPublicViewObservation,
    configuration_slot_update: Option<ConnectorDocumentPublicationSlotUpdate>,
}

impl MvPublicationAdmissionParts {
    fn finish(self, admission: ConnectorDocumentManagementAdmission) -> AdmittedMvPublication {
        AdmittedMvPublication {
            mutation: StatementMutation::new(admission.operation_id().to_bytes()),
            admission,
            managed_target: self.managed_target,
            source_revision: self.source_revision,
            previous_logical_rows: self.previous_logical_rows,
            interpretation: self.interpretation,
            versions: self.versions,
            public_view: self.public_view,
            repartitioned: false,
            replacement: None,
            partition_replace: None,
            configuration_slot_update: self.configuration_slot_update,
        }
    }
}

fn publication_admission_protocol(message: &'static str) -> super::application::MvApplicationError {
    super::application::MvApplicationError::new(
        super::application::MvApplicationErrorKind::Engine,
        message,
    )
}

impl MvPublicationAdmissionReceiving {
    pub(crate) fn new() -> Self {
        Self {
            input: std::sync::OnceLock::new(),
            document: std::sync::OnceLock::new(),
            body: std::sync::Mutex::new(MvPublicationAdmissionBody::default()),
        }
    }

    fn claim(&self) -> Result<(), super::application::MvApplicationError> {
        let mut body = self
            .body
            .lock()
            .expect("MV publication admission receiving");
        if body.claimed {
            return Err(publication_admission_protocol(
                "MV publication admission receiving was already claimed",
            ));
        }
        body.claimed = true;
        Ok(())
    }

    fn refuse(&self, error: super::application::MvApplicationError) {
        let mut body = self
            .body
            .lock()
            .expect("MV publication admission receiving");
        assert!(body.result.is_none() && !body.taken);
        body.result = Some(Err(error));
    }

    pub(crate) fn take_admitted_in(
        &self,
        target: &mut Option<AdmittedMvPublication>,
    ) -> Result<(), super::application::MvApplicationError> {
        if target.is_some() {
            return Err(publication_admission_protocol(
                "MV publication admission target is not empty",
            ));
        }
        let mut body = self
            .body
            .lock()
            .expect("MV publication admission receiving");
        match body.result.as_ref() {
            Some(Err(error)) => return Err(error.clone()),
            None => {
                return Err(publication_admission_protocol(
                    "MV publication admission has no unconsumed result",
                ));
            }
            Some(Ok(_)) => {}
        }
        // No fallible validation, foreign call, or destructor follows take.
        let Some(Ok(admitted)) = body.result.take() else {
            unreachable!("checked MV admission result")
        };
        *target = Some(admitted);
        body.taken = true;
        Ok(())
    }
}

pub(crate) fn admit_mv_publication_in(
    planning: &ConnectorControlPlanningPin,
    projection: &novarocks_mv::persistence::keyed_documents::StoredKeyedMvProjection,
    publication_id: LakePublicationId,
    context: &ConnectorRequestContext,
    receiving: &MvPublicationAdmissionReceiving,
) -> Result<(), super::application::MvApplicationError> {
    use super::application::{MvApplicationError, MvApplicationErrorKind};
    receiving.claim()?;
    let input = MvPublicationAdmissionInput {
        planning: planning.clone(),
        projection: projection.clone(),
        publication_id,
        context: context.clone(),
    };
    if receiving.input.set(input).is_err() {
        unreachable!("single claimed MV admission input")
    }
    let input = receiving.input.get().expect("installed MV admission input");
    let run: Result<(), super::application::MvApplicationError> = (|| {
        let catalog = input
            .planning
            .binding()
            .catalog_handle()
            .map_err(|error| {
                MvApplicationError::from_connector(MvApplicationErrorKind::Engine, error)
            })?
            .clone();
        let source = input.projection.facts.source_revision();
        input
            .context
            .original_operation_control()
            .check_active()
            .map_err(|error| {
                MvApplicationError::from_connector(MvApplicationErrorKind::Engine, error)
            })?;
        let document_lease = input
            .planning
            .derive_document_storage_lease()
            .map_err(|error| {
                MvApplicationError::from_connector(MvApplicationErrorKind::Engine, error)
            })?;
        let request = ConnectorDocumentManagementAdmissionRequest::try_new(
            document_lease.owner().clone(),
            catalog.clone(),
            ConnectorMutationOperationId::from_bytes(input.publication_id.to_bytes()),
            source.target.clone(),
            Some(source.target_object_id.clone()),
            ConnectorDocumentManagementOperation::Publication,
            input.context.clone(),
        )
        .map_err(|error| {
            MvApplicationError::from_connector(MvApplicationErrorKind::Engine, error)
        })?;
        let managed_target = ManagedMvTarget::try_new(
            catalog,
            source.target.clone(),
            source.target_object_id.clone(),
        )
        .map_err(|error| {
            MvApplicationError::new(
                MvApplicationErrorKind::Engine,
                format!("name the MV publication target: {error:?}"),
            )
        })?;
        let parts = MvPublicationAdmissionParts {
            managed_target,
            source_revision: source.clone(),
            previous_logical_rows: input
                .projection
                .facts
                .publication()
                .map_or(Some(0), |publication| publication.logical_result_rows),
            interpretation: input.projection.facts.interpretation().clone(),
            versions: input.projection.facts.versions().clone(),
            public_view: input.projection.facts.public_view().clone(),
            configuration_slot_update: None,
        };
        receiving
            .body
            .lock()
            .expect("MV publication admission receiving")
            .prepared = Some(parts);
        if receiving
            .document
            .set(MvPublicationAdmissionDocument {
                documents: document_lease,
                request,
            })
            .is_err()
        {
            unreachable!("single claimed MV document admission")
        }
        let document = receiving
            .document
            .get()
            .expect("installed MV document admission");
        // Foreign provider callback and all error projection are outside the
        // receiving lock. On panic the original input, request and lease stay.
        let admission = document
            .documents
            .admit_management(document.request.clone())
            .map_err(|error| {
                MvApplicationError::from_connector(MvApplicationErrorKind::Engine, error)
            })?;
        let mut body = receiving
            .body
            .lock()
            .expect("MV publication admission receiving");
        let parts = body.prepared.take().expect("prepared MV admission parts");
        body.result = Some(Ok(parts.finish(admission)));
        Ok(())
    })();
    if let Err(error) = &run {
        receiving.refuse(error.clone());
    }
    run
}

#[cfg(test)]
#[path = "staged_create/admitted_current_tests.rs"]
pub(crate) mod admitted_current_tests;

#[derive(Debug)]
struct PublicationBaseConflict {
    expected: Option<i64>,
    current: Option<i64>,
}

impl std::fmt::Display for PublicationBaseConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Failed to commit the transaction during refresh materialized view: table main moved from {:?} to {:?}",
            self.expected, self.current
        )
    }
}

impl std::error::Error for PublicationBaseConflict {}

impl novarocks_failure_types::FailureProjection for PublicationBaseConflict {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{
            FailureClass, FailureFact, connector_reason::ICEBERG_COMMIT_VALIDATION_CONFLICT,
        };
        FailureFact::new(FailureClass::Dependency, ICEBERG_COMMIT_VALIDATION_CONFLICT)
    }
}

pub(crate) fn check_publication_base(
    fixed: bool,
    expected: Option<i64>,
    current: Option<i64>,
) -> Result<(), super::application::MvApplicationError> {
    use super::application::{MvApplicationError, MvApplicationErrorKind};
    if fixed && expected != current {
        let conflict = PublicationBaseConflict { expected, current };
        return Err(MvApplicationError::new(
            MvApplicationErrorKind::BindingInvalidated,
            conflict.to_string(),
        )
        .with_original_failure(novarocks_failure_types::SharedFailureCause::new(conflict)));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn publication_admission_refusal_retains_the_original_cause() {
        use super::super::application::{MvApplicationError, MvApplicationErrorKind};
        use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
        let receiving = MvPublicationAdmissionReceiving::new();
        receiving.claim().unwrap();
        let failure = MvApplicationError::from_connector(
            MvApplicationErrorKind::Engine,
            ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "original admission refusal",
            ),
        );
        let cause = failure.original_failure().unwrap().clone();
        receiving.refuse(failure);
        let mut target = None;
        let observed = receiving.take_admitted_in(&mut target).unwrap_err();
        assert_eq!(observed.original_failure(), Some(&cause));
        assert!(receiving.claim().is_err());
    }

    #[test]
    fn a_fixed_publication_refuses_main_movement_before_send() {
        use novarocks_failure_types::{
            FailureProjection, connector_reason::ICEBERG_COMMIT_VALIDATION_CONFLICT,
        };
        assert!(check_publication_base(false, Some(11), Some(12)).is_ok());
        assert!(check_publication_base(true, Some(11), Some(11)).is_ok());
        for expected in [None, Some(11)] {
            let error = check_publication_base(true, expected, Some(12)).unwrap_err();
            assert_eq!(
                error.original_failure().unwrap().failure_fact().reason(),
                ICEBERG_COMMIT_VALIDATION_CONFLICT
            );
        }
    }
}
