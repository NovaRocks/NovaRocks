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

//! The atomic point of MV CREATE.
//!
//! A staged target is invisible: it has no catalog entry until it is
//! published, and the publish carries the canonical definition, interpretation
//! and configuration documents in the same commit. There is deliberately no
//! visible empty table in between and no descriptor written afterwards.
//!
//! The publish writes no data and initially carries no snapshot. Later slot
//! changes may leave an empty parent snapshot; a missing P remains a first
//! refresh witness only when both file totals are known zero.

use std::collections::BTreeMap;
use std::sync::Arc;

use novarocks_mv::management::{
    EffectDisposition, EffectIdentity, EffectResponsibility, EffectScope, ManagedMvTarget,
    ManagementDependencySet, ManagementEntrance, ManagementEntranceObligation, ManagementRequest,
    ManagementTimestamp, ProcessIncarnation,
};
use novarocks_mv::persistence::codec::{DefinitionDocument, InterpretationDocument};
use novarocks_mv::persistence::definition::MvAcceleratorSourceRevision;
use novarocks_mv::persistence::publication_facts::MvPublicationInputs;
use novarocks_mv::readiness::MvCurrentProjectionRequest;
use novarocks_spi::connector::document_storage::{
    ConnectorDocumentManagementAdmission, ConnectorDocumentManagementAdmissionRequest,
    ConnectorDocumentManagementOperation, ConnectorDocumentPublicationSlotUpdate,
    ConnectorDocumentStorage,
};
use novarocks_spi::connector::{
    CatalogHandle, ConnectorControlPlanningPin, ConnectorExactSemanticRevision,
    ConnectorMutationOperationId, ConnectorRequestContext, ConnectorTableIdentity,
    ConnectorTableObjectId, LakePublicationId,
};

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

pub(crate) fn now_management_timestamp() -> Result<ManagementTimestamp, String> {
    now_unix_millis().map(ManagementTimestamp::from_unix_millis)
}

pub(crate) fn now_unix_millis() -> Result<u64, String> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| "system clock is before the Unix epoch".to_string())?;
    u64::try_from(now.as_millis()).map_err(|_| "system clock exceeds u64 milliseconds".to_string())
}

/// Re-observe Current at the exact target after the finite expiry operation.
#[cfg(novarocks_dev_controls)]
pub(crate) fn install_configured_current_projection(
    entrance: &ManagementEntrance,
    readiness: &crate::mv::domain::readiness::MvReadinessPort,
    connector_control: &dyn novarocks_spi::connector::ConnectorControlResolver,
    request: MvCurrentProjectionRequest,
    public: &novarocks_spi::connector::ConnectorCurrentView,
    operation_id: uuid::Uuid,
) -> Result<(), String> {
    let source = ManagedTargetCurrentSource {
        entrance,
        connector_control,
        public,
        published: None,
        convergence: MvConvergence::CommittedEffect,
    };
    readiness
        .observe_current_and_install(operation_id, request, &source)
        .map(|_| ())
        .map_err(|error| format!("install the configured MV Current projection: {error}"))
}

pub(crate) fn metadata_only_current_matches(
    expected: &novarocks_mv::persistence::keyed_documents::MvKeyedDocumentProjection,
    observed: &novarocks_mv::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
) -> bool {
    let source = expected.source_revision();
    observed.view.table == source.target
        && observed.view.object_id == source.target_object_id
        && observed.view.current_snapshot == expected.metadata_version().snapshot_id()
        && observed.publication_snapshot == expected.publication_carrier_snapshot()
        && observed.configuration_revision == source.configuration_revision
        && observed.publication_revision == source.publication_revision
        && &observed.definition == expected.definition()
        && &observed.interpretation == expected.interpretation()
        && &observed.versions == expected.versions()
        && &observed.configuration == expected.configuration()
        && observed.publication.as_ref() == expected.publication()
}

/// The output one publication committed, as the committing statement knows it.
///
/// The observation that installs the projection has to read back this exact
/// output: a target that has moved on to a later publication is not the one
/// this statement published.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PublishedOutput {
    pub(crate) snapshot_id: i64,
}

/// Borrowed services for one original Current projection; owns no request state.
pub(crate) struct CurrentProjectionServices<'a> {
    pub(crate) entrance: &'a ManagementEntrance,
    pub(crate) readiness: &'a crate::mv::domain::readiness::MvReadinessExecution,
    pub(crate) connector_control: &'a dyn novarocks_spi::connector::ConnectorControlResolver,
    pub(crate) metadata_cpu: &'a CurrentProjectionMetadataCpu,
    pub(crate) registration: &'a CurrentProjectionCapture,
}

/// Observe and install through the caller's original request view. The caller
/// keeps `registration` and this exact F in its stable Action/Management source;
/// a returned business result does not close the registration child.
async fn install_current_projection_async_in(
    services: CurrentProjectionServices<'_>,
    catalog: CatalogHandle,
    target: novarocks_mv::product::MvTarget,
    operation_id: uuid::Uuid,
    published: Option<PublishedOutput>,
    convergence: MvConvergence,
    context: ConnectorRequestContext,
    public: Option<&novarocks_spi::connector::ConnectorCurrentView>,
) -> Result<(), novarocks_mv::readiness::MvProjectionError> {
    let CurrentProjectionServices {
        entrance,
        readiness,
        connector_control,
        metadata_cpu,
        registration,
    } = services;
    let request = MvCurrentProjectionRequest::try_new(catalog, target, context)?;
    let source = OriginalManagedTargetCurrentSource {
        entrance,
        connector_control,
        published,
        convergence,
        metadata_cpu,
        registration,
        public,
    };
    readiness
        .observe_current_and_install(operation_id, request, &source)
        .await
        .map(|_| ())
}

pub(crate) async fn install_created_current_projection_async_in(
    entrance: &ManagementEntrance,
    readiness: &crate::mv::domain::readiness::MvReadinessExecution,
    connector_control: &dyn novarocks_spi::connector::ConnectorControlResolver,
    catalog: CatalogHandle,
    target: novarocks_mv::product::MvTarget,
    operation_id: uuid::Uuid,
    context: ConnectorRequestContext,
    metadata_cpu: &CurrentProjectionMetadataCpu,
    registration: &CurrentProjectionCapture,
    public: Option<&novarocks_spi::connector::ConnectorCurrentView>,
) -> Result<(), novarocks_mv::readiness::MvProjectionError> {
    install_current_projection_async_in(
        CurrentProjectionServices {
            entrance,
            readiness,
            connector_control,
            metadata_cpu,
            registration,
        },
        catalog,
        target,
        operation_id,
        None,
        MvConvergence::CommittedEffect,
        context,
        public,
    )
    .await
}

pub(crate) async fn install_admitted_current_projection_async_in(
    entrance: &ManagementEntrance,
    readiness: &crate::mv::domain::readiness::MvReadinessExecution,
    connector_control: &dyn novarocks_spi::connector::ConnectorControlResolver,
    catalog: CatalogHandle,
    target: novarocks_mv::product::MvTarget,
    operation_id: uuid::Uuid,
    context: ConnectorRequestContext,
    metadata_cpu: &CurrentProjectionMetadataCpu,
    registration: &CurrentProjectionCapture,
    public: Option<&novarocks_spi::connector::ConnectorCurrentView>,
) -> Result<(), novarocks_mv::readiness::MvProjectionError> {
    install_current_projection_async_in(
        CurrentProjectionServices {
            entrance,
            readiness,
            connector_control,
            metadata_cpu,
            registration,
        },
        catalog,
        target,
        operation_id,
        None,
        MvConvergence::AdmittedCurrent,
        context,
        public,
    )
    .await
}

pub(crate) async fn install_published_current_projection_async_in(
    services: CurrentProjectionServices<'_>,
    catalog: CatalogHandle,
    target: novarocks_mv::product::MvTarget,
    operation_id: uuid::Uuid,
    published: Option<PublishedOutput>,
    context: ConnectorRequestContext,
    public: &novarocks_spi::connector::ConnectorCurrentView,
) -> Result<(), novarocks_mv::readiness::MvProjectionError> {
    install_current_projection_async_in(
        services,
        catalog,
        target,
        operation_id,
        published,
        MvConvergence::CommittedEffect,
        context,
        Some(public),
    )
    .await
}

#[derive(Clone, Debug)]
pub(crate) struct CommittedMvMarker {
    pub(crate) operation: uuid::Uuid,
    pub(crate) key: novarocks_spi::connector::ConnectorMarkerKey,
    pub(crate) value: novarocks_spi::connector::ConnectorMarkerValue,
    pub(crate) original_view: Option<novarocks_spi::connector::KeyedDocumentView>,
    pub(crate) completion_error: Option<super::application::MvApplicationError>,
}

pub(crate) async fn install_marked_current_projection_async_in(
    services: CurrentProjectionServices<'_>,
    catalog: CatalogHandle,
    expected: Arc<novarocks_mv::persistence::keyed_documents::MvKeyedDocumentProjection>,
    marker: CommittedMvMarker,
    context: ConnectorRequestContext,
    public: &novarocks_spi::connector::ConnectorCurrentView,
) -> Result<(), novarocks_mv::readiness::MvProjectionError> {
    install_current_projection_async_in(
        services,
        catalog,
        expected.target(),
        marker.operation,
        None,
        MvConvergence::CommittedMarker {
            expected,
            marker: Box::new(marker),
        },
        context.after_external_effect(),
        Some(public),
    )
    .await
}

/// Observe one target through the same management entrance, using the
/// convergence requirement appropriate to its current admission state.
///
/// The same sealed observation both mints the management admission and
/// supplies the documents, so readiness can never be installed from one read
/// and admitted by another.
#[cfg(novarocks_dev_controls)]
struct ManagedTargetCurrentSource<'a> {
    entrance: &'a ManagementEntrance,
    connector_control: &'a dyn novarocks_spi::connector::ConnectorControlResolver,
    public: &'a novarocks_spi::connector::ConnectorCurrentView,
    /// The output this observation must read back, absent when the effect
    /// published nothing.
    published: Option<PublishedOutput>,
    convergence: MvConvergence,
}

/// Why management is being reopened, which decides how the entrance is asked.
#[derive(Clone, Debug)]
enum MvConvergence {
    /// A manageable target remains admitted after a configuration observation
    /// or resolved slot change; its live admission is renewed from Current.
    AdmittedCurrent,
    /// An effect this process committed must be re-observed before management
    /// reopens.
    CommittedEffect,
    CommittedMarker {
        expected: Arc<novarocks_mv::persistence::keyed_documents::MvKeyedDocumentProjection>,
        marker: Box<CommittedMvMarker>,
    },
}

impl MvConvergence {
    fn verify_marker(
        &self,
        observed: &novarocks_mv::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
    ) -> Result<(), String> {
        if let Self::CommittedMarker { expected, marker } = self
            && (!metadata_only_current_matches(expected, observed)
                || observed.view.markers.get(&marker.key) != Some(&marker.value)
                || marker.original_view.as_ref().is_some_and(|original| {
                    !super::refresh::pending_fence::matches_marked_current(
                        original,
                        &marker.key,
                        &marker.value,
                        observed,
                        true,
                    )
                }))
        {
            return Err("MV marker settlement observed a different binding or marker".into());
        }
        Ok(())
    }
}

pub(crate) fn keyed_request(
    lease: &ConnectorDocumentStorage,
    table: ConnectorTableIdentity,
    object: ConnectorTableObjectId,
    context: ConnectorRequestContext,
) -> novarocks_spi::connector::KeyedDocumentObservationRequest {
    novarocks_spi::connector::KeyedDocumentObservationRequest {
        owner: lease.owner().clone(),
        catalog_handle: lease.catalog_handle().clone(),
        target: table,
        object_id: object,
        context,
    }
}

fn validate_current_capture_target(
    table: &ConnectorTableIdentity,
    binding: &novarocks_spi::connector::ConnectorTableObjectBinding,
) -> Result<(), String> {
    if &binding.metadata.identity != table {
        return Err("MV provider bound a different target".into());
    }
    Ok(())
}

/// Compare object evidence before asking the Provider for any ancestors.
fn current_for_captured_view(
    lease: &ConnectorControlPlanningPin,
    binding: &novarocks_spi::connector::ConnectorTableObjectBinding,
    public: &novarocks_spi::connector::ConnectorCurrentView,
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

fn validate_current_publication_carrier(
    published: Option<PublishedOutput>,
    observed: &novarocks_mv::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
) -> Result<(), String> {
    if let Some(published) = published
        && observed.publication_snapshot != Some(published.snapshot_id)
    {
        return Err(
            "MV Current observation did not retain the committed publication carrier".into(),
        );
    }
    Ok(())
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
    error: novarocks_spi::connector::ConnectorError,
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
    public: Option<&'a novarocks_spi::connector::ConnectorCurrentView>,
    entrance: &'a ManagementEntrance,
    connector_control: &'a dyn novarocks_spi::connector::ConnectorControlResolver,
    published: Option<PublishedOutput>,
    convergence: MvConvergence,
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
        (
            novarocks_mv::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
            novarocks_mv::management::MvCurrentManagementAdmission,
        ),
        novarocks_mv::readiness::MvProjectionError,
    > {
        use novarocks_mv::readiness::{MvProjectionError, MvProjectionErrorKind};
        let conflict = |e: String| MvProjectionError::new(MvProjectionErrorKind::SourceConflict, e);
        self.registration.claim_current()?;
        let catalog = request
            .target()
            .catalog()
            .ok_or_else(|| conflict("MV target has no catalog".into()))?;
        let instance = novarocks_spi::connector::ConnectorInstanceId::parse(catalog)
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
                novarocks_spi::connector::ConnectorTableObjectCaptureRequest {
                    table: table.clone(),
                    resolution: novarocks_spi::connector::ConnectorTableResolution::StrictBaseTable,
                    selector: novarocks_spi::connector::ConnectorTableObjectSelector::Current,
                    context: request.context().clone(),
                },
            )
            .await
            .map_err(current_metadata_cpu::CaptureFailure::into_projection)?;
        validate_current_capture_target(&table, &binding).map_err(conflict)?;
        let observed = if let Some(public) = self.public {
            current_for_captured_view(&lease, &binding, public, request.context().clone())?
                .ok_or_else(|| conflict("CREATE storage has no managed MV root".into()))?
        } else {
            #[cfg(test)]
            let observed = crate::mv::domain::lake_rebuild::current_from_named_table(
                &lease,
                &binding.metadata,
                request.context().clone(),
            )
            .map_err(MvProjectionError::from)?;
            #[cfg(not(test))]
            return Err(conflict("MV Current lacks its observed public view".into()));
            #[cfg(test)]
            {
                if observed.view.object_id != binding.object_id {
                    return Err(conflict(
                        "MV Current differs from its captured object".into(),
                    ));
                }
                observed
            }
        };
        validate_current_publication_carrier(self.published, &observed).map_err(conflict)?;
        self.convergence
            .verify_marker(&observed)
            .map_err(conflict)?;
        let admission = self
            .entrance
            .bind_named_current(&observed, lease.control_runtime_id());
        Ok((observed, admission))
    }
}

#[cfg(novarocks_dev_controls)]
#[async_trait::async_trait]
impl novarocks_mv::readiness::MvKeyedCurrentProjectionSource for ManagedTargetCurrentSource<'_> {
    async fn observe_current_keyed(
        &self,
        request: novarocks_mv::readiness::MvCurrentProjectionRequest,
    ) -> Result<
        (
            novarocks_mv::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
            novarocks_mv::management::MvCurrentManagementAdmission,
        ),
        novarocks_mv::readiness::MvProjectionError,
    > {
        use novarocks_mv::readiness::{MvProjectionError, MvProjectionErrorKind};
        let conflict = |e: String| MvProjectionError::new(MvProjectionErrorKind::SourceConflict, e);
        let catalog = request
            .target()
            .catalog()
            .ok_or_else(|| conflict("MV target has no catalog".into()))?;
        let instance = novarocks_spi::connector::ConnectorInstanceId::parse(catalog)
            .map_err(|e| conflict(e.to_string()))?;
        let lease = self
            .connector_control
            .acquire_current(&instance)
            .map_err(|e| conflict(e.to_string()))?;
        if lease
            .binding()
            .catalog_handle()
            .map_err(|e| conflict(e.to_string()))?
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
        let binding = lease
            .binding()
            .metadata()
            .capture_table_object_binding(
                novarocks_spi::connector::ConnectorTableObjectCaptureRequest {
                    table: table.clone(),
                    resolution: novarocks_spi::connector::ConnectorTableResolution::StrictBaseTable,
                    selector: novarocks_spi::connector::ConnectorTableObjectSelector::Current,
                    context: request.context().clone(),
                },
            )
            .map_err(|e| conflict(e.to_string()))?;
        validate_current_capture_target(&table, &binding).map_err(conflict)?;
        let observed =
            current_for_captured_view(&lease, &binding, self.public, request.context().clone())?
                .ok_or_else(|| {
                    MvProjectionError::from(
                        novarocks_mv::persistence::documents::MvDocumentError::Contract(
                            "Materialized view storage has no managed binding".into(),
                        ),
                    )
                })?;
        validate_current_publication_carrier(self.published, &observed).map_err(conflict)?;
        self.convergence
            .verify_marker(&observed)
            .map_err(conflict)?;
        let admission = self
            .entrance
            .bind_named_current(&observed, lease.control_runtime_id());
        Ok((observed, admission))
    }
}

/// One admitted MV publication: the management lease it commits under and the
/// provider admission its declaration is built from.
///
/// The lease is held for the whole publication. Dropping it without an
/// explicit terminal records `CommitUnknown`, which is the conservative answer
/// when nobody could say whether the commit happened.
pub(crate) struct AdmittedMvPublication {
    management: ManagementEntranceObligation,
    admission: ConnectorDocumentManagementAdmission,
    /// The exact target and incarnation this publication took responsibility
    /// under, so the responsibility it dispatches cannot name another.
    managed_target: ManagedMvTarget,
    incarnation: ProcessIncarnation,
    /// The exact D/L generation the entrance admitted this publication
    /// against. P references both revisions, so they are retained here rather
    /// than re-read at commit time, where they could name a later generation
    /// than the one this publication was admitted for.
    source_revision: MvAcceleratorSourceRevision,
    /// Logical cardinality of that same admitted P, not physical file totals.
    previous_logical_rows: Option<u64>,
    definition: DefinitionDocument,
    interpretation: InterpretationDocument,
    versions: novarocks_mv::persistence::keyed_documents::MvKeyedVersions,
    public_view: Option<novarocks_mv::persistence::keyed_documents::MvPublicViewObservation>,
    repartitioned: bool,
    replacement: Option<novarocks_mv::persistence::keyed_documents::MvKeyedVersions>,
    markers_remove: std::collections::BTreeSet<novarocks_spi::connector::ConnectorMarkerKey>,
    content_pending: Option<Arc<super::refresh::pending_fence::PendingFence>>,
    full_refresh_markers: Option<novarocks_spi::connector::KeyedFullRefreshMarkers>,
    partition_replace:
        Option<novarocks_spi::connector::read_stack::ConnectorMvTargetPartitionSelection>,
    explicit_recovery: Option<novarocks_mv::persistence::codec::RecoveryRecord>,
    released_pending: std::sync::OnceLock<
        std::collections::BTreeSet<novarocks_spi::connector::ConnectorMarkerKey>,
    >,
    configuration_slot_update: Option<ConnectorDocumentPublicationSlotUpdate>,
}

impl AdmittedMvPublication {
    pub(crate) fn bind_publication_target(
        &self,
        intent: novarocks_mv::publication::MvRefreshPublicationIntent,
    ) -> Result<novarocks_mv::publication::MvRefreshPublicationIntent, String> {
        match &self.public_view {
            Some(public) => intent.with_public_target(public),
            #[cfg(test)]
            None => Ok(intent),
            #[cfg(not(test))]
            None => Err("MV refresh publication has no observed public view".into()),
        }
    }

    pub(crate) fn bind_content_pending(
        &mut self,
        fence: Arc<super::refresh::pending_fence::PendingFence>,
    ) -> Result<(), String> {
        if self.interpretation.is_aggregate()
            || self.content_pending.is_some()
            || self.replacement.is_some()
        {
            return Err("MV publication cannot bind this Pending fence".into());
        }
        self.previous_logical_rows = fence.baseline_rows();
        self.markers_remove.insert(fence.key().clone());
        self.content_pending = Some(fence);
        Ok(())
    }

    pub(crate) const fn admission(&self) -> &ConnectorDocumentManagementAdmission {
        &self.admission
    }

    pub(crate) fn root_binding(&self) -> novarocks_spi::connector::DocumentIdentity {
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
        planning_pin: &ConnectorControlPlanningPin,
        public: &novarocks_spi::connector::ConnectorCurrentView,
        context: &ConnectorRequestContext,
        metadata_cpu: &CurrentProjectionMetadataCpu,
        registration: &CurrentProjectionCapture,
    ) -> Result<(), super::application::MvApplicationError> {
        use super::application::{MvApplicationError, MvApplicationErrorKind};
        use novarocks_mv::persistence::{
            codec::RecoverySource, keyed_documents::resolve_rebuild_view_documents,
        };
        use novarocks_spi::connector::{
            ConnectorTableObjectCaptureRequest, ConnectorTableObjectSelector,
            ConnectorTableResolution,
        };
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
        let damage = self.explicit_recovery.as_ref().and_then(|recovery| {
            recovery
                .recovered_from
                .iter()
                .find(|source| matches!(source, RecoverySource::DamagedPublication { .. }))
        });
        let documents = if let Some(damage) = damage {
            // Recheck the original damaged snapshot and its independently proven root.
            let context = crate::connector::context_for_planning_pin_typed(planning_pin, context)
                .map_err(connector)?;
            let independent = document_lease
                .project_keyed_rebuild_documents_from_observed(&binding.metadata, context)
                .map_err(|error| document_error(error.into()))?;
            let documents = resolve_rebuild_view_documents(
                independent,
                document_lease.catalog_handle().clone(),
                public,
            )
            .map_err(document_error)?;
            if documents.damaged_publication.as_ref() != Some(damage) {
                return Err(domain("MV rebuild target changed after computation".into()));
            }
            documents
        } else {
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
        let released =
            novarocks_mv::persistence::keyed_documents::released_pending_marker_keys(&documents)
                .map_err(|error| domain(error.to_string()))?;
        self.released_pending.set(released).map_err(|_| {
            domain("MV publication rechecked its released Pending markers twice".into())
        })
    }

    fn validate_current_dependency_binding(
        &self,
        binding: &novarocks_spi::connector::ConnectorTableObjectBinding,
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
            || (self.full_refresh_markers.is_none()
                && documents.publication_revision != self.source_revision.publication_revision)
        {
            return Err(
                "MV definition, interpretation or publication changed after computation".into(),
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
        if let Some(fence) = &self.content_pending {
            fence.verify(documents)?;
        }
        Ok(())
    }

    /// Take responsibility for this publication's commit.
    ///
    /// Called immediately before the provider call that commits, because that
    /// is the moment after which nobody can say the effect did not happen.
    /// Until then a failed statement leaves the target untouched and still
    /// admitting; afterwards every path must reach an explicit terminal.
    pub(crate) fn mark_dispatched(
        &mut self,
        publication_id: LakePublicationId,
    ) -> Result<(), String> {
        self.management
            .mark_dispatched(EffectResponsibility::new(
                EffectIdentity::from_bytes(publication_id.to_bytes()),
                self.managed_target.clone(),
                self.incarnation.clone(),
                EffectScope::CATALOG_COMMIT,
                now_management_timestamp()?,
            ))
            .map_err(|error| format!("dispatch the MV publication effect: {error:?}"))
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
        preview: &novarocks_spi::connector::ConnectorManagedPartitionSpecPreview,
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
        markers_remove: std::collections::BTreeSet<novarocks_spi::connector::ConnectorMarkerKey>,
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
            || self.public_view.as_ref() != Some(public_view)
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
        self.markers_remove = markers_remove;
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
            novarocks_spi::connector::KeyedPublication,
            novarocks_spi::connector::ConnectorMvRefreshState,
        ),
        String,
    > {
        let base_versions = self.replacement.as_ref().unwrap_or(&self.versions);
        let versions = if self.repartitioned {
            base_versions
                .with_interpretation(&self.definition, &self.interpretation)
                .map_err(|error| error.to_string())?
        } else {
            base_versions.clone()
        };
        let versions = match &self.public_view {
            Some(public) => versions
                .for_view_publication(&self.interpretation, public, inputs)
                .map_err(|error| error.to_string())?,
            None => versions,
        };
        if self.replacement.is_none()
            && !self.repartitioned
            && (versions.definition_revision() != self.source_revision.definition_revision
                || versions.interpretation_revision()
                    != self.source_revision.interpretation_revision)
        {
            return Err("MV publication D/L identities changed after admission".into());
        }
        let public = self
            .public_view
            .as_ref()
            .ok_or("MV publication has no original view version")?;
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
        use novarocks_mv::persistence::keyed_documents::{
            keyed_publication_document_set, keyed_recovery_publication_document_set,
        };
        let mut documents = match &self.explicit_recovery {
            Some(record) => {
                keyed_recovery_publication_document_set(&versions, &publication, record)
            }
            None => keyed_publication_document_set(&versions, &publication),
        }
        .map_err(|e| format!("encode MV publication record: {e}"))?;
        documents
            .markers_remove
            .extend(self.markers_remove.iter().cloned());
        if let Some(released) = self.released_pending.get() {
            documents.markers_remove.extend(released.iter().cloned());
        }
        Ok((documents, refresh_state))
    }

    /// Close either the local admission or the dispatched publication with
    /// its actual outcome. A pre-dispatch refusal owns no external effect.
    pub(crate) fn record_unknown_publication(
        self,
        publication_id: LakePublicationId,
        original: &novarocks_spi::connector::ExternalMutationEvidence,
        observation: Option<Arc<novarocks_spi::connector::KeyedWriteObservation>>,
    ) -> Result<(), String> {
        self.management
            .record_unknown_publication(publication_id, original, observation)
            .map_err(|error| format!("retain original MV publication evidence: {error:?}"))
    }

    pub(crate) fn record_terminal(self, disposition: EffectDisposition) -> Result<(), String> {
        self.management
            .record_publication_terminal(disposition)
            .map_err(|error| {
                format!("record the MV publication terminal responsibility: {error:?}")
            })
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
    partition_removal: Option<novarocks_spi::connector::ConnectorMvPartitionRemoval>,
}

#[derive(Clone, Copy)]
pub(crate) struct AggregatePublicationSnapshot {
    pub(crate) snapshot_id: i64,
}

impl AdmittedMvDataPublication {
    pub(crate) fn bind_partition_replace(
        &mut self,
        removal: novarocks_spi::connector::ConnectorMvPartitionRemoval,
    ) -> Result<(), String> {
        if self.publication.interpretation.is_aggregate()
            || self.publication.content_pending.is_some()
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
    ) -> Option<&novarocks_spi::connector::read_stack::ConnectorMvTargetPartitionSelection> {
        self.publication.partition_replace.as_ref()
    }

    pub(crate) fn partition_removal(
        &self,
    ) -> Option<&novarocks_spi::connector::ConnectorMvPartitionRemoval> {
        self.partition_removal.as_ref()
    }

    pub(crate) fn bind_full_refresh_markers(
        &mut self,
        frozen: novarocks_spi::connector::KeyedFullRefreshMarkers,
        recovery: Option<novarocks_mv::persistence::codec::RecoveryRecord>,
    ) -> Result<(), String> {
        if self.publication.interpretation.is_aggregate()
            || self.publication.content_pending.is_some()
            || self.publication.full_refresh_markers.is_some()
            || (self.publication.partition_replace.is_some() && recovery.is_some())
        {
            return Err("MV full refresh cannot bind those marker requirements".into());
        }
        self.publication.full_refresh_markers = Some(frozen);
        self.publication.explicit_recovery = recovery;
        Ok(())
    }

    pub(crate) fn full_refresh_markers(
        &self,
    ) -> Option<&novarocks_spi::connector::KeyedFullRefreshMarkers> {
        self.publication.full_refresh_markers.as_ref()
    }

    pub(crate) fn content_pending(
        &self,
    ) -> Option<&Arc<super::refresh::pending_fence::PendingFence>> {
        self.publication.content_pending.as_ref()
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
        view_sources: Vec<(novarocks_spi::connector::ConnectorMvSourceName, i32)>,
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
    pub(crate) fn mark_dispatched(
        &mut self,
        publication_id: LakePublicationId,
    ) -> Result<(), String> {
        self.publication.mark_dispatched(publication_id)
    }

    pub(crate) async fn recheck_current_dependencies_async(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        public: &novarocks_spi::connector::ConnectorCurrentView,
        context: &ConnectorRequestContext,
        metadata_cpu: &CurrentProjectionMetadataCpu,
        registration: &CurrentProjectionCapture,
    ) -> Result<(), super::application::MvApplicationError> {
        self.publication
            .recheck_current_dependencies_async(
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
            novarocks_spi::connector::KeyedPublication,
            novarocks_spi::connector::ConnectorMvRefreshState,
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
        original: &novarocks_spi::connector::ExternalMutationEvidence,
        observation: Option<Arc<novarocks_spi::connector::KeyedWriteObservation>>,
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
/// Its future only borrows the slot; neither a refusal nor an unwinding foreign
/// admission call can drop the only granted management lease.
///
/// The Action must retain the slot through the original future's actual exit
/// (including its raw-health path). This slot does not grant publication or
/// Current authority: only the original entrance and document lease do that.
pub(crate) struct MvPublicationAdmissionReceiving {
    input: std::sync::OnceLock<MvPublicationAdmissionInput>,
    document: std::sync::OnceLock<MvPublicationAdmissionDocument>,
    body: std::sync::Mutex<MvPublicationAdmissionBody>,
}

struct MvPublicationAdmissionInput {
    entrance: ManagementEntrance,
    planning: ConnectorControlPlanningPin,
    projection: novarocks_mv::persistence::keyed_documents::StoredKeyedMvProjection,
    management_dependencies: ManagementDependencySet,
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
    management: Option<ManagementEntranceObligation>,
    prepared: Option<MvPublicationAdmissionParts>,
    result: Option<Result<AdmittedMvPublication, super::application::MvApplicationError>>,
    taken: bool,
}

// All potentially failing or allocating preparation precedes the final move
// of the original management lease. Finishing these parts only moves fields.
struct MvPublicationAdmissionParts {
    managed_target: ManagedMvTarget,
    incarnation: ProcessIncarnation,
    source_revision: MvAcceleratorSourceRevision,
    previous_logical_rows: Option<u64>,
    definition: DefinitionDocument,
    interpretation: InterpretationDocument,
    versions: novarocks_mv::persistence::keyed_documents::MvKeyedVersions,
    public_view: Option<novarocks_mv::persistence::keyed_documents::MvPublicViewObservation>,
    configuration_slot_update: Option<ConnectorDocumentPublicationSlotUpdate>,
}

impl MvPublicationAdmissionParts {
    fn finish(
        self,
        management: ManagementEntranceObligation,
        admission: ConnectorDocumentManagementAdmission,
    ) -> AdmittedMvPublication {
        AdmittedMvPublication {
            management,
            admission,
            managed_target: self.managed_target,
            incarnation: self.incarnation,
            source_revision: self.source_revision,
            previous_logical_rows: self.previous_logical_rows,
            definition: self.definition,
            interpretation: self.interpretation,
            versions: self.versions,
            public_view: self.public_view,
            repartitioned: false,
            replacement: None,
            markers_remove: Default::default(),
            content_pending: None,
            full_refresh_markers: None,
            partition_replace: None,
            explicit_recovery: None,
            released_pending: std::sync::OnceLock::new(),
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
        // Do not retire the management turn while the failure is being passed
        // back to the Action. Its stable slot remains the only lease owner.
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

/// Admits the data publication on the original management and Provider leases.
pub(crate) async fn admit_mv_publication_async_in(
    entrance: &ManagementEntrance,
    planning: &ConnectorControlPlanningPin,
    projection: &novarocks_mv::persistence::keyed_documents::StoredKeyedMvProjection,
    management_dependencies: ManagementDependencySet,
    publication_id: LakePublicationId,
    context: &ConnectorRequestContext,
    cancelled: impl std::future::Future<Output = ()> + Send,
    receiving: &MvPublicationAdmissionReceiving,
) -> Result<(), super::application::MvApplicationError> {
    use super::application::{MvApplicationError, MvApplicationErrorKind};
    receiving.claim()?;
    let input = MvPublicationAdmissionInput {
        entrance: entrance.clone(),
        planning: planning.clone(),
        projection: projection.clone(),
        management_dependencies,
        publication_id,
        context: context.clone(),
    };
    if receiving.input.set(input).is_err() {
        unreachable!("single claimed MV admission input")
    }
    let input = receiving.input.get().expect("installed MV admission input");
    let run: Result<(), super::application::MvApplicationError> = async {
        let catalog = input
            .planning
            .binding()
            .catalog_handle()
            .map_err(|error| {
                MvApplicationError::from_connector(MvApplicationErrorKind::Engine, error)
            })?
            .clone();
        let source = input.projection.facts.source_revision();
        let request = ManagementRequest::try_new(
            catalog.clone(),
            source.target.clone(),
            Some(source.target_object_id.clone()),
            ConnectorDocumentManagementOperation::Publication,
            Some(input.management_dependencies.clone()),
            EffectScope::CATALOG_COMMIT,
        )
        .map_err(|error| {
            MvApplicationError::new(
                MvApplicationErrorKind::Engine,
                format!("build the MV publication admission request: {error:?}"),
            )
        })?;
        let management = input
            .entrance
            .acquire_async(request, cancelled)
            .await
            .map_err(|error| {
                MvApplicationError::new(
                    MvApplicationErrorKind::Engine,
                    format!("admit the MV publication through the management entrance: {error:?}"),
                )
            })?;
        // This is the first operation after the gate returns its lease. The
        // subsequent document author cannot unwind through a temporary owner.
        receiving
            .body
            .lock()
            .expect("MV publication admission receiving")
            .management = Some(management);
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
            incarnation: input.entrance.incarnation().clone(),
            source_revision: source.clone(),
            previous_logical_rows: input
                .projection
                .facts
                .publication()
                .map_or(Some(0), |publication| publication.logical_result_rows),
            definition: input.projection.facts.definition().clone(),
            interpretation: input.projection.facts.interpretation().clone(),
            versions: input.projection.facts.versions().clone(),
            public_view: input.projection.facts.public_view().cloned(),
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
        let management = body
            .management
            .take()
            .expect("original MV management lease");
        body.result = Some(Ok(parts.finish(management, admission)));
        Ok(())
    }
    .await;
    if let Err(error) = &run {
        receiving.refuse(error.clone());
    }
    run
}

#[cfg(test)]
#[path = "staged_create/admitted_current_tests.rs"]
pub(crate) mod admitted_current_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_mv::management::CreateIntent;

    fn admission_wait_fixture() -> (
        ManagementEntrance,
        ConnectorControlPlanningPin,
        novarocks_mv::persistence::keyed_documents::StoredKeyedMvProjection,
        ConnectorRequestContext,
    ) {
        use novarocks_mv::persistence::keyed_documents::StoredKeyedMvProjection;
        use novarocks_mv::product::MvTarget;
        use novarocks_spi::connector::*;
        let facts = super::super::test_admission::sample_keyed_projection(
            MvTarget::from_parts(Some("ice"), "sales", "mv"),
            Some(17),
        );
        let source = facts.source_revision();
        let entrance = ManagementEntrance::new(
            novarocks_mv::management::DeploymentOwner::parse("test-deployment").unwrap(),
            ProcessIncarnation::parse("test-process").unwrap(),
        );
        let instance = source.target.instance_id.clone();
        let binding =
            novarocks_catalog::test_support::test_control_binding_for(instance.clone(), 8)
                .with_catalog_properties(super::super::test_admission::catalog_properties(
                    &instance,
                ))
                .unwrap();
        let planning = ConnectorControlPlanningPin::new(Arc::new(binding), || {});
        let context = ConnectorRequestContext::try_new(
            std::time::Instant::now() + std::time::Duration::from_secs(30),
            ConnectorStopOwner::new().view(),
            4096,
            65536,
        )
        .unwrap();
        (
            entrance,
            planning,
            StoredKeyedMvProjection { mv_id: 1, facts },
            context,
        )
    }

    fn admission_blocker_request(
        planning: &ConnectorControlPlanningPin,
        projection: &novarocks_mv::persistence::keyed_documents::StoredKeyedMvProjection,
    ) -> ManagementRequest {
        ManagementRequest::for_create_intent(
            CreateIntent::try_new(
                planning.binding().catalog_handle().unwrap().clone(),
                projection.facts.source_revision().target.clone(),
                EffectIdentity::from_bytes(*uuid::Uuid::now_v7().as_bytes()),
            )
            .unwrap(),
            EffectScope::CATALOG_COMMIT,
        )
    }

    #[tokio::test]
    async fn publication_admission_wait_keeps_original_input_and_caller_cancellation() {
        use std::future::{Future, pending};
        use std::task::{Context, Poll};
        let (entrance, planning, projection, context) = admission_wait_fixture();
        let blocker = entrance
            .acquire_async(admission_blocker_request(&planning, &projection), pending())
            .await
            .unwrap();
        let receiving = MvPublicationAdmissionReceiving::new();
        let publication_id = LakePublicationId::try_from_uuid(uuid::Uuid::now_v7()).unwrap();
        let management_dependencies = projection
            .facts
            .management_dependencies(planning.control_runtime_id());
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let mut future = std::pin::pin!(admit_mv_publication_async_in(
            &entrance,
            &planning,
            &projection,
            management_dependencies.clone(),
            publication_id,
            &context,
            async move { stopped.await.unwrap() },
            &receiving,
        ));
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        assert!(matches!(future.as_mut().poll(&mut cx), Poll::Pending));
        assert_eq!(
            receiving.input.get().unwrap().publication_id,
            publication_id
        );
        assert_eq!(&receiving.input.get().unwrap().projection, &projection);
        assert!(receiving.body.lock().unwrap().management.is_none());
        assert!(receiving.document.get().is_none());
        // Reentry cannot make a second ticket or replace the original input.
        assert!(
            admit_mv_publication_async_in(
                &entrance,
                &planning,
                &projection,
                management_dependencies,
                publication_id,
                &context,
                pending(),
                &receiving,
            )
            .await
            .is_err()
        );
        stop.send(()).unwrap();
        let original = future.await.unwrap_err();
        let mut target = None;
        assert_eq!(
            receiving.take_admitted_in(&mut target).unwrap_err(),
            original
        );
        assert!(target.is_none());
        assert!(receiving.document.get().is_none());
        drop(blocker);
        // The cancelled admission's original FIFO ticket has really retired.
        let next = entrance
            .acquire_async(admission_blocker_request(&planning, &projection), pending())
            .await
            .unwrap();
        drop(next);
    }

    #[tokio::test]
    async fn publication_admission_refusal_retains_same_cause_and_granted_turn() {
        use super::super::application::{MvApplicationError, MvApplicationErrorKind};
        use novarocks_spi::connector::{ConnectorError, ConnectorErrorKind};
        let (entrance, planning, projection, _) = admission_wait_fixture();
        let granted = entrance
            .acquire_async(
                admission_blocker_request(&planning, &projection),
                std::future::pending(),
            )
            .await
            .unwrap();
        let receiving = MvPublicationAdmissionReceiving::new();
        receiving.claim().unwrap();
        // Exercise lease custody using a real, undispatched entrance turn;
        // this does not fabricate a publication admission or installed Current.
        receiving.body.lock().unwrap().management = Some(granted);
        let failure = MvApplicationError::from_connector(
            MvApplicationErrorKind::Engine,
            ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "original admission refusal",
            ),
        );
        let cause = failure.original_failure().unwrap().clone();
        receiving.refuse(failure);
        let mut next = entrance
            .request(
                admission_blocker_request(&planning, &projection),
                novarocks_mv::activity::MvActivityOwner::Create,
            )
            .unwrap();
        assert!(next.try_acquire().unwrap().is_none());
        let mut target = None;
        let observed = receiving.take_admitted_in(&mut target).unwrap_err();
        assert_eq!(observed.original_failure(), Some(&cause));
        assert!(receiving.claim().is_err());
        assert!(next.try_acquire().unwrap().is_none());
        drop(receiving);
        let actual_next = next
            .try_acquire()
            .unwrap()
            .expect("lease exits only with its receiving owner");
        drop(actual_next);
    }
}
