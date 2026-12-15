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

//! Original Provider custody borrowed by the existing CREATE product transition.

use super::{
    CaptureFailure, CurrentMetadataCapture, CurrentProjectionCapture, CurrentProjectionMetadataCpu,
    new_current_metadata_capture,
};
use crate::mv::domain::{
    application::{MvApplicationError, MvApplicationErrorKind, MvCreateProjectionSeed},
    iceberg_refresh::{IcebergMvCorePorts, IcebergMvCreatePlan},
};
use crate::query_execution::{
    maintenance::io_admission::MetadataIoAdmission,
    mv_assembly::{
        activation_cpu::{
            MvWriteActivationOriginal, MvWriteActivationOutput, MvWriteActivationRequest,
        },
        create_publication::{CreatePublicationInput, CreatePublicationOutput, EmptyCreateWrite},
        refresh_preparation::turn_custody::{MvRefreshTurnCustody, MvTurnFailure},
    },
};
use novarocks_connector_api::connector::document_storage::{
    ConnectorDocumentManagementAdmission, ConnectorDocumentManagementAdmissionRequest,
    ConnectorDocumentManagementOperation, ConnectorDocumentStorage, KeyedCreateIntent,
};
use novarocks_connector_api::connector::{
    ConnectorCatalogMutationOperation, ConnectorCatalogMutationReceiving,
    ConnectorControlPlanningPin, ConnectorMaterializedViewMutation, ConnectorMutationFailure,
    ConnectorMvTablePurgeCondition, ConnectorObservedSlot, ConnectorRequestContext,
    ConnectorStagedCreateAbortOutcome, ConnectorStagedCreateAbortRequest,
    ConnectorStagedCreateNeededCommitted, ConnectorStagedCreatePrepareOutcome,
    ConnectorStagedCreatePrepareRequest, ConnectorStagedCreatePublication,
    ConnectorStagedCreatePublicationAdjudicationOutcome,
    ConnectorStagedCreatePublicationAdjudicationRequest, ConnectorStagedCreatePublicationPayload,
    ConnectorStagedCreatePublicationReceiving, ConnectorStagedCreatePublishOutcome,
    ConnectorStagedCreatePublishRequest, ConnectorStagedCreateSession, ConnectorStagedTableHandle,
    ConnectorTableObjectCaptureRequest, ConnectorTableResolution, ConnectorViewRequest,
    ExternalMutationEffect, ExternalMutationFinalization, ExternalMutationOutcome,
    MV_RESULT_DOCUMENT_OWNER,
};
use novarocks_connector_types::CreatePolicy;
use novarocks_connector_types::{
    CatalogHandle, ConnectorError, ConnectorMutationOperationId, ConnectorTableIdentity,
    ConnectorTableObjectId, ConnectorTableObjectSelector, LakePublicationId,
};
use novarocks_failure_types::SharedFailureCause;
use novarocks_mv::{
    management::{
        CreateIntent, EffectDisposition, EffectIdentity, EffectScope, ManagedMvTarget,
        ManagementAdmissionError, ManagementCreateAdmission, ManagementEntrance,
        ManagementEntranceObligation, ManagementRequest,
    },
    persistence::{aggregate_state::AggregateStateBinding, create_documents::MvCreateDocuments},
    product::{MvCreatePublicationOutcome, MvCreatedTarget, MvStagedTarget, MvTarget},
};
use novarocks_query::{
    api::{StatementBackendHealthFailure, StatementExternalEffectDisposition},
    cancellation::QueryCancellationView,
    session_error::{QueryServiceError, QueryServiceErrorKind},
};
use novarocks_state_store::StateStoreExecutionRequests;
use std::{
    future::{Future, poll_fn},
    mem::ManuallyDrop,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
};
#[path = "private_aggregate_create.rs"]
pub(crate) mod private_aggregate_create;
use private_aggregate_create::{PrivateAggregateCreate, PrivateAggregateCreateReceiving};
#[path = "replace_original.rs"]
mod replace_original;

pub(crate) struct CreateOriginalInput {
    pub(crate) public: Option<Arc<super::public_definition::PreparedMvPublicDefinition>>,
    pub(crate) public_name: Option<Arc<Vec<novarocks_mv::management::PublicMvMutationObligation>>>,
    pub(crate) replacement:
        Option<Arc<crate::query_execution::mv_assembly::create_preparation::ObservedMvReplacement>>,
    pub(crate) plan: Arc<IcebergMvCreatePlan>,
    pub(crate) seed: Arc<MvCreateProjectionSeed>,
    pub(crate) ports: IcebergMvCorePorts,
    pub(crate) planning: ConnectorControlPlanningPin,
    pub(crate) session_properties:
        Arc<novarocks_query::sql::session::registry::SessionPropertyInputs>,
    pub(crate) operation_id: uuid::Uuid,
    pub(crate) context: ConnectorRequestContext,
    pub(crate) cancellation: QueryCancellationView,
    pub(crate) name_metadata_cpu: Arc<CurrentProjectionMetadataCpu>,
    pub(crate) io: Arc<MetadataIoAdmission>,
    pub(crate) cpu: MvRefreshTurnCustody,
}
#[derive(Clone, Debug)]
pub(crate) struct CreatePhaseFailure {
    pub(crate) service: QueryServiceError,
    pub(crate) domain: Option<MvApplicationError>,
}
impl CreatePhaseFailure {
    pub(crate) fn name_admission(error: ManagementAdmissionError) -> Self {
        let cause = SharedFailureCause::new(error);
        Self {
            domain: Some(
                MvApplicationError::new(MvApplicationErrorKind::Unavailable, cause.detail())
                    .with_original_failure(cause.clone()),
            ),
            service: QueryServiceError::unavailable_with_cause(cause),
        }
    }
}
impl From<MvApplicationError> for CreatePhaseFailure {
    fn from(domain: MvApplicationError) -> Self {
        let service = crate::query::product_command_service_error(
            crate::mv::command::mv_application_command_error(domain.clone()),
        );
        Self {
            service,
            domain: Some(domain),
        }
    }
}
#[derive(Clone, Copy, Eq, PartialEq)]
enum Phase {
    Prepare,
    Stage,
    Publish,
    Abort,
    Project,
    Register,
}
type OriginalFuture = Pin<Box<dyn Future<Output = ()> + Send>>;
#[derive(Default)]
struct OriginalCall {
    future: Option<ManuallyDrop<OriginalFuture>>,
    phase: Option<Phase>,
    borrowed: bool,
    drop_started: bool,
    poisoned: bool,
}
/// This header is installed in the Action before its first phase borrower.
/// Its Future owns only an Arc of State, which has no back-reference to this
/// header or Future. Unknown custody therefore creates no strong cycle.
pub(crate) struct CreateOriginal {
    state: Arc<State>,
    call: Mutex<OriginalCall>,
    health: StatementBackendHealthFailure,
    poisoned: AtomicBool,
    physical_exit: AtomicBool,
    physical_failure: Mutex<Option<StatementBackendHealthFailure>>,
    close_refusal: Mutex<Option<ConnectorError>>,
}
struct State {
    body: Mutex<Option<Box<Body>>>,
    response: Mutex<Option<Result<(), CreatePhaseFailure>>>,
    publication: ConnectorStagedCreatePublicationReceiving,
    aggregate_create: PrivateAggregateCreateReceiving,
    stage_raw: Mutex<Option<Result<ConnectorStagedCreatePrepareOutcome, ConnectorError>>>,
    abort_raw: Mutex<Option<Result<ConnectorStagedCreateAbortOutcome, ConnectorError>>>,
    adjudication_raw:
        Mutex<Option<Result<ConnectorStagedCreatePublicationAdjudicationOutcome, ConnectorError>>>,
    public_view: ConnectorCatalogMutationReceiving,
    view_compensation: ConnectorCatalogMutationReceiving,
    result_compensation: ConnectorCatalogMutationReceiving,
    aggregate_compensation: ConnectorCatalogMutationReceiving,
    reset: ConnectorCatalogMutationReceiving,
    reset_committed: AtomicBool,
    current: CurrentProjectionCapture,
    observed_create_receipt:
        Mutex<Option<novarocks_connector_api::connector::ConnectorStagedCreateReceipt>>,
    name_capture: Arc<CurrentMetadataCapture>,
}
struct Body {
    input: CreateOriginalInput,
    entrance: Arc<ManagementEntrance>,
    catalog: CatalogHandle,
    table: ConnectorTableIdentity,
    target: MvTarget,
    operation: ConnectorMutationOperationId,
    document_storage: ConnectorDocumentStorage,
    staged_session: ConnectorStagedCreateSession,
    intent: CreateIntent,
    management: Option<Result<ManagementEntranceObligation, ManagementAdmissionError>>,
    admission: Option<ConnectorDocumentManagementAdmission>,
    request: Option<ConnectorStagedCreatePrepareRequest>,
    stage_result: Option<Result<ConnectorStagedCreatePrepareOutcome, ConnectorError>>,
    handle: Option<ConnectorStagedTableHandle>,
    cpu_result: Option<Result<MvWriteActivationOutput, MvApplicationError>>,
    empty: EmptyCreateWrite,
    private_state: Option<PrivateAggregateCreate>,
    created_aggregate_state: Option<AggregateStateBinding>,
    keyed: Option<KeyedCreateIntent>,
    reset: Option<ConnectorCatalogMutationOperation>,
    documents: Option<MvCreateDocuments>,
    publication: Option<ConnectorStagedCreatePublication>,
    publication_result: Option<Result<ConnectorStagedCreatePublishOutcome, ConnectorError>>,
    committed_public_view: Option<novarocks_connector_types::ConnectorCurrentView>,
    abort_result: Option<Result<ConnectorStagedCreateAbortOutcome, ConnectorError>>,
    terminal: Option<Result<(), CreatePhaseFailure>>,
    project: Option<ProjectInput>,
    projected: bool,
}
struct ProjectInput {
    requests: Arc<dyn StateStoreExecutionRequests>,
    metadata_cpu: Arc<CurrentProjectionMetadataCpu>,
}
struct BodyLoan<'a> {
    state: &'a State,
    body: Option<Box<Body>>,
}
impl std::ops::Deref for BodyLoan<'_> {
    type Target = Body;
    fn deref(&self) -> &Body {
        self.body.as_ref().unwrap()
    }
}
impl std::ops::DerefMut for BodyLoan<'_> {
    fn deref_mut(&mut self) -> &mut Body {
        self.body.as_mut().unwrap()
    }
}
impl Drop for BodyLoan<'_> {
    fn drop(&mut self) {
        let body = self.body.take().unwrap();
        let mut slot = self.state.body.lock().unwrap_or_else(|p| p.into_inner());
        assert!(slot.is_none(), "same original CREATE Body receiver");
        *slot = Some(body);
    }
}
impl State {
    fn try_loan(&self) -> Option<BodyLoan<'_>> {
        let body = self.body.lock().unwrap_or_else(|p| p.into_inner()).take()?;
        Some(BodyLoan {
            state: self,
            body: Some(body),
        })
    }
    fn loan(&self) -> BodyLoan<'_> {
        self.try_loan().expect("one original CREATE Body borrower")
    }
    async fn run(&self, phase: Phase) -> Result<(), CreatePhaseFailure> {
        let mut body = self.loan();
        match phase {
            Phase::Prepare => body.prepare(&self.name_capture).await,
            Phase::Stage => body.stage(self).await,
            Phase::Publish => body.publish(self).await,
            Phase::Abort => body.abort(self).await,
            Phase::Project => body.project(self).await,
            Phase::Register => body.register(),
        }
    }
}
/// No prepared handle, lease, session or business result travels in this Ready
/// value. Dropping a borrower leaves the same original Future in the header.
pub(crate) struct CreatePhaseFuture {
    source: Arc<CreateOriginal>,
}
impl Future for CreatePhaseFuture {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.source.poll_progress(cx)
    }
}
struct CallLoan<'a> {
    source: &'a CreateOriginal,
    future: Option<ManuallyDrop<OriginalFuture>>,
    normal: bool,
}
impl Drop for CallLoan<'_> {
    fn drop(&mut self) {
        let mut call = self.source.call.lock().unwrap_or_else(|p| p.into_inner());
        assert!(
            call.future.is_none() && call.borrowed,
            "same original CREATE F receiver"
        );
        call.future = self.future.take();
        call.borrowed = false;
        if !self.normal {
            call.poisoned = true;
            self.source.poisoned.store(true, Ordering::Release)
        }
    }
}
struct CloseGuard<'a> {
    source: &'a CreateOriginal,
    normal: bool,
}
impl Drop for CloseGuard<'_> {
    fn drop(&mut self) {
        if !self.normal {
            self.source.poisoned.store(true, Ordering::Release)
        }
    }
}
#[derive(Debug)]
struct OriginalExitUnproven;
impl std::fmt::Display for OriginalExitUnproven {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("original CREATE phase exit is unproven")
    }
}
impl std::error::Error for OriginalExitUnproven {}

impl CreateOriginal {
    pub(crate) fn new(mut input: CreateOriginalInput) -> Result<Arc<Self>, MvApplicationError> {
        let descriptor = input.planning.binding().descriptor();
        if descriptor.instance_id.as_str() != input.plan.target.catalog
            || descriptor.provider_id.as_str() != "iceberg"
        {
            return Err(invalid(
                "CREATE plan does not name the selected Iceberg generation",
            ));
        }
        let catalog = input
            .planning
            .binding()
            .catalog_handle()
            .map_err(provider)?
            .clone();
        let entrance = input.ports.management_entrance().map_err(invalid)?.clone();
        let table = ConnectorTableIdentity {
            instance_id: descriptor.instance_id.clone(),
            namespace: input.public.as_ref().map_or_else(
                || Arc::from(input.plan.target.namespace.as_str()),
                |public| public.storage().namespace[0].clone(),
            ),
            table: input.public.as_ref().map_or_else(
                || Arc::from(input.plan.target.table.as_str()),
                |public| public.storage().name.clone(),
            ),
        };
        let target = MvTarget::try_new(
            Some(input.plan.target.catalog.clone()),
            input.plan.target.namespace.clone(),
            input.plan.target.table.clone(),
        )
        .map_err(|error| invalid(error.to_string()))?;
        let operation = ConnectorMutationOperationId::from_bytes(*input.operation_id.as_bytes());
        let intent = CreateIntent::try_new(
            catalog.clone(),
            table.clone(),
            EffectIdentity::from_bytes(*input.operation_id.as_bytes()),
        )
        .map_err(|e| invalid(format!("freeze CREATE intent: {e:?}")))?;
        let document_storage = input
            .planning
            .derive_document_storage_lease()
            .map_err(provider)?;
        let staged_session = input
            .planning
            .derive_staged_create_lease()
            .map_err(provider)?;
        if staged_session.owner() != &input.plan.storage.binding {
            return Err(MvApplicationError::new(
                MvApplicationErrorKind::BindingInvalidated,
                "MV storage property declarations belong to a replaced catalog binding",
            ));
        }
        input.context = input.context.with_io_admission(input.io.clone());
        // All rejection above precedes installing any management or Provider work.
        let empty = EmptyCreateWrite::new(Arc::clone(&input.session_properties));
        let private_state = input
            .plan
            .aggregate_state_layout
            .as_ref()
            .map(|_| PrivateAggregateCreate::new(input.session_properties.clone()));
        Ok(Arc::new(Self {
            state: Arc::new(State {
                body: Mutex::new(Some(Box::new(Body {
                    input,
                    entrance,
                    catalog,
                    table,
                    target,
                    operation,
                    document_storage,
                    staged_session,
                    intent,
                    management: None,
                    admission: None,
                    request: None,
                    stage_result: None,
                    handle: None,
                    cpu_result: None,
                    empty,
                    private_state,
                    created_aggregate_state: None,
                    keyed: None,
                    reset: None,
                    documents: None,
                    publication: None,
                    publication_result: None,
                    committed_public_view: None,
                    abort_result: None,
                    terminal: None,
                    project: None,
                    projected: false,
                }))),
                response: Mutex::new(None),
                publication: ConnectorStagedCreatePublicationReceiving::default(),
                aggregate_create: PrivateAggregateCreateReceiving::default(),
                stage_raw: Mutex::new(None),
                abort_raw: Mutex::new(None),
                adjudication_raw: Mutex::new(None),
                public_view: ConnectorCatalogMutationReceiving::new(),
                view_compensation: ConnectorCatalogMutationReceiving::new(),
                result_compensation: ConnectorCatalogMutationReceiving::new(),
                aggregate_compensation: ConnectorCatalogMutationReceiving::new(),
                reset: ConnectorCatalogMutationReceiving::new(),
                reset_committed: AtomicBool::new(false),
                current: CurrentProjectionCapture::new(),
                observed_create_receipt: Mutex::new(None),
                name_capture: new_current_metadata_capture(),
            }),
            call: Mutex::new(OriginalCall::default()),
            poisoned: AtomicBool::new(false),
            physical_exit: AtomicBool::new(false),
            physical_failure: Mutex::new(None),
            close_refusal: Mutex::new(None),
            health: StatementBackendHealthFailure::actual_exit_unproven(
                "CREATE phase actual exit is unproven",
                Arc::new(OriginalExitUnproven),
            ),
        }))
    }
    fn phase(self: &Arc<Self>, phase: Phase) -> CreatePhaseFuture {
        assert!(
            !self.poisoned.load(Ordering::Acquire),
            "poisoned CREATE Source cannot start another phase"
        );
        assert!(
            self.state
                .response
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_none(),
            "receive original CREATE response first"
        );
        let mut call = self.call.lock().unwrap_or_else(|p| p.into_inner());
        assert!(
            call.future.is_none() && !call.borrowed && call.phase.is_none(),
            "one CREATE phase borrower"
        );
        let state = self.state.clone();
        call.future = Some(ManuallyDrop::new(Box::pin(async move {
            let result = state.run(phase).await;
            *state.response.lock().unwrap_or_else(|p| p.into_inner()) = Some(result);
        })));
        call.phase = Some(phase);
        self.physical_exit.store(false, Ordering::Release);
        call.drop_started = false;
        CreatePhaseFuture {
            source: self.clone(),
        }
    }
    pub(crate) fn prepare(self: &Arc<Self>) -> CreatePhaseFuture {
        self.phase(Phase::Prepare)
    }
    pub(crate) fn stage(self: &Arc<Self>) -> CreatePhaseFuture {
        self.phase(Phase::Stage)
    }
    pub(crate) fn publish(self: &Arc<Self>) -> CreatePhaseFuture {
        self.phase(Phase::Publish)
    }
    pub(crate) fn abort(self: &Arc<Self>) -> CreatePhaseFuture {
        self.phase(Phase::Abort)
    }
    pub(crate) fn register(self: &Arc<Self>) -> CreatePhaseFuture {
        self.phase(Phase::Register)
    }
    pub(crate) fn project(
        self: &Arc<Self>,
        requests: Arc<dyn StateStoreExecutionRequests>,
        metadata_cpu: Arc<CurrentProjectionMetadataCpu>,
    ) -> CreatePhaseFuture {
        {
            let mut body = self.state.loan();
            assert!(body.project.is_none(), "one CREATE Current invocation");
            body.project = Some(ProjectInput {
                requests,
                metadata_cpu,
            });
        }
        self.phase(Phase::Project)
    }
    pub(crate) fn poll_progress(&self, cx: &mut Context<'_>) -> Poll<()> {
        let future = {
            let mut call = self.call.lock().unwrap_or_else(|p| p.into_inner());
            if call.poisoned || call.borrowed || call.drop_started {
                return Poll::Pending;
            }
            let Some(future) = call.future.take() else {
                return Poll::Ready(());
            };
            call.borrowed = true;
            future
        };
        let mut loan = CallLoan {
            source: self,
            future: Some(future),
            normal: false,
        };
        match loan.future.as_mut().unwrap().as_mut().poll(cx) {
            Poll::Pending => {
                loan.normal = true;
                Poll::Pending
            }
            Poll::Ready(()) => {
                // State.run restored the Body and received its result before
                // this potentially foreign destructor. Never drop it twice.
                self.call
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .drop_started = true;
                unsafe { ManuallyDrop::drop(loan.future.as_mut().unwrap()) };
                loan.future.take();
                {
                    let mut call = self.call.lock().unwrap_or_else(|p| p.into_inner());
                    call.drop_started = false;
                    call.phase = None;
                }
                loan.normal = true;
                Poll::Ready(())
            }
        }
    }
    pub(crate) fn take_phase_result_in(
        &self,
        target: &mut Option<Result<(), CreatePhaseFailure>>,
    ) -> Result<(), MvApplicationError> {
        if target.is_some() {
            return Err(invalid("CREATE phase result target is occupied"));
        }
        let call = self.call.lock().unwrap_or_else(|p| p.into_inner());
        if call.phase.is_some() || call.borrowed || call.poisoned {
            return Err(invalid("CREATE phase has not actually exited"));
        }
        drop(call);
        let mut slot = self
            .state
            .response
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if slot.is_none() {
            return Err(invalid("CREATE phase has no original response"));
        }
        *target = slot.take();
        Ok(())
    }
    pub(crate) fn staged_target(&self) -> Result<MvStagedTarget, MvApplicationError> {
        let body = self
            .state
            .try_loan()
            .ok_or_else(|| invalid("CREATE Body is still borrowed"))?;
        if body.handle.is_none() && body.reset.is_none() {
            return Err(invalid("CREATE has no exact staged target"));
        }
        Ok(MvStagedTarget {
            target: body.target.clone(),
            staged_operation_id: body.input.operation_id,
        })
    }
    fn observed_create_publication(&self) -> bool {
        self.state
            .observed_create_receipt
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_some()
    }
    pub(crate) fn observed_projection_cpu(
        &self,
    ) -> Result<Option<Arc<CurrentProjectionMetadataCpu>>, MvApplicationError> {
        let body = self
            .state
            .try_loan()
            .ok_or_else(|| invalid("CREATE Body is still borrowed"))?;
        Ok(
            (self.observed_create_publication() || body.input.replacement.is_some())
                .then(|| Arc::clone(&body.input.name_metadata_cpu)),
        )
    }
    pub(crate) fn created_target(&self) -> Result<Option<MvCreatedTarget>, MvApplicationError> {
        if let Some(body) = self.state.try_loan()
            && let Some(replacement) = &body.input.replacement
        {
            return Ok(body
                .committed_public_view
                .as_ref()
                .map(|_| MvCreatedTarget {
                    target: body.target.clone(),
                    object_id: replacement.current.view.object_id.clone(),
                }));
        }
        if !self.observed_create_publication()
            && self
                .state
                .publication
                .observation()
                .applied_receipt()
                .is_none()
        {
            return Ok(None);
        }
        let body = self
            .state
            .try_loan()
            .ok_or_else(|| invalid("CREATE Body is still borrowed"))?;
        let object = body
            .handle
            .as_ref()
            .and_then(|h| h.document_target())
            .ok_or_else(|| invalid("applied CREATE has no exact prepared target"))?
            .object_id()
            .clone();
        Ok(Some(MvCreatedTarget {
            target: body.target.clone(),
            object_id: object,
        }))
    }
    pub(crate) fn product_publication_outcome(
        &self,
    ) -> Result<Option<MvCreatePublicationOutcome>, MvApplicationError> {
        if self.observed_create_publication() || self.reset_committed() {
            return self
                .created_target()
                .map(|created| created.map(MvCreatePublicationOutcome::Applied));
        }
        let observation = self.state.publication.observation();
        if observation.validation() != Some(Ok(())) {
            return Ok(None);
        }
        match observation.raw_outcome() {
            Some(Ok(ConnectorStagedCreatePublishOutcome::Applied { .. })) => self
                .created_target()
                .map(|created| created.map(MvCreatePublicationOutcome::Applied)),
            Some(Ok(ConnectorStagedCreatePublishOutcome::NoOp { .. })) => {
                Ok(Some(MvCreatePublicationOutcome::NoOp))
            }
            _ => Ok(None),
        }
    }
    pub(crate) fn needed_committed(&self) -> Option<ConnectorStagedCreateNeededCommitted> {
        self.state.publication.observation().needed_committed()
    }
    pub(crate) fn publish_outcome(
        &self,
    ) -> Option<Result<ConnectorStagedCreatePublishOutcome, ConnectorError>> {
        self.state.publication.observation().raw_outcome()
    }
    pub(crate) fn existing_finalization_context(
        &self,
    ) -> Option<Result<ConnectorRequestContext, ConnectorError>> {
        self.state.publication.observation().finalization_context()
    }
    pub(crate) fn external_effect_disposition(&self) -> Option<StatementExternalEffectDisposition> {
        use StatementExternalEffectDisposition as Effect;
        let mut effects = Effect::combine(
            self.state.aggregate_create.effect(),
            self.storage_effect_disposition(),
        );
        for receiving in [
            &self.state.public_view,
            &self.state.view_compensation,
            &self.state.result_compensation,
            &self.state.aggregate_compensation,
        ] {
            let observed = receiving.observation();
            let effect = match observed.validated_outcome() {
                Some(Ok(ExternalMutationOutcome::KnownCommitted {
                    effect: ExternalMutationEffect::Applied,
                    ..
                })) => Some(Effect::KnownCommitted),
                Some(Ok(ExternalMutationOutcome::KnownUncommitted { .. })) => {
                    Some(Effect::KnownUncommitted)
                }
                Some(Ok(ExternalMutationOutcome::CommitUnknown { .. })) => {
                    Some(Effect::CommitUnknown)
                }
                Some(Ok(_)) => None,
                _ if observed.provider_call_started() => Some(Effect::CommitUnknown),
                _ => None,
            };
            effects = Effect::combine(effects, effect);
        }
        effects
    }
    fn storage_effect_disposition(&self) -> Option<StatementExternalEffectDisposition> {
        if self.reset_committed()
            || self.observed_create_publication()
            || self
                .state
                .publication
                .observation()
                .applied_receipt()
                .is_some()
        {
            return Some(StatementExternalEffectDisposition::KnownCommitted);
        }
        if matches!(
            self.state.reset.observation().validated_outcome(),
            Some(Ok(ExternalMutationOutcome::CommitUnknown { .. }))
        ) {
            return Some(StatementExternalEffectDisposition::CommitUnknown);
        }
        if self.state.publication.observation().confirmed_not_sent() {
            return Some(StatementExternalEffectDisposition::KnownUncommitted);
        }
        match self.publish_outcome() {
            Some(Ok(ConnectorStagedCreatePublishOutcome::CommitUnknown { .. })) => {
                Some(StatementExternalEffectDisposition::CommitUnknown)
            }
            Some(Ok(
                ConnectorStagedCreatePublishOutcome::Conflict { .. }
                | ConnectorStagedCreatePublishOutcome::KnownUncommitted { .. },
            )) => Some(StatementExternalEffectDisposition::KnownUncommitted),
            _ => None,
        }
    }
    pub(crate) fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        if self.poisoned.load(Ordering::Acquire)
            || [
                &self.state.public_view,
                &self.state.view_compensation,
                &self.state.result_compensation,
                &self.state.aggregate_compensation,
                &self.state.reset,
            ]
            .into_iter()
            .any(ConnectorCatalogMutationReceiving::foreign_exit_unproven)
            || self.state.publication.observation().foreign_exit_unproven()
            || self.state.aggregate_create.foreign_exit_unproven()
        {
            return Some(self.health.clone());
        }
        if let Some(health) = self
            .physical_failure
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .cloned()
        {
            return Some(health);
        }
        if let Some(health) = self
            .state
            .current
            .local_health_failure()
            .or_else(|| self.state.name_capture.local_health_failure())
        {
            return Some(health);
        }
        let body = self.state.body.lock().unwrap_or_else(|p| p.into_inner());
        body.as_ref().and_then(|body| {
            body.empty
                .local_health_failure()
                .or_else(|| {
                    body.private_state
                        .as_ref()
                        .and_then(PrivateAggregateCreate::local_health_failure)
                })
                .or_else(|| body.input.cpu.local_health_failure())
        })
    }
    pub(crate) fn physical_exit_observed(&self) -> bool {
        self.physical_exit.load(Ordering::Acquire)
    }
    pub(crate) fn poll_closed(&self, cx: &mut Context<'_>) -> Poll<()> {
        let mut foreign = CloseGuard {
            source: self,
            normal: false,
        };
        let result = self.poll_closed_original(cx);
        foreign.normal = true;
        result
    }
    fn poll_closed_original(&self, cx: &mut Context<'_>) -> Poll<()> {
        if self.poisoned.load(Ordering::Acquire) {
            return Poll::Pending;
        }
        if self.poll_progress(cx).is_pending() {
            return Poll::Pending;
        }
        let Some(mut body) = self.state.try_loan() else {
            return Poll::Pending;
        };
        if self.state.name_capture.poll_closed(cx).is_pending()
            || body.empty.poll_closed(cx).is_pending()
            || body
                .private_state
                .as_mut()
                .is_some_and(|source| source.poll_closed(cx).is_pending())
        {
            return Poll::Pending;
        }
        if let Some(publication) = body.publication.as_mut()
            && publication.poll_closed(cx).is_pending()
        {
            return Poll::Pending;
        }
        if self.state.current.poll_capture_closed(cx).is_pending() {
            return Poll::Pending;
        }
        match body.input.cpu.poll_closed(cx) {
            Poll::Ready(Ok(())) => {}
            Poll::Ready(Err(health)) => {
                let rejected = {
                    let mut slot = self
                        .physical_failure
                        .lock()
                        .unwrap_or_else(|p| p.into_inner());
                    if slot.is_none() {
                        *slot = Some(health);
                        None
                    } else {
                        Some(health)
                    }
                };
                drop(rejected);
                return Poll::Pending;
            }
            Poll::Pending => return Poll::Pending,
        }
        // Release actual CPU/gate/MIO resources even if the original Provider
        // graph remains Unknown. Retained graph/payload is a separate lifetime.
        match body.input.io.poll_actual_quiescent_continuing(cx) {
            Poll::Ready(Ok(_)) => {}
            Poll::Ready(Err(health)) => {
                let rejected = {
                    let mut slot = self
                        .physical_failure
                        .lock()
                        .unwrap_or_else(|p| p.into_inner());
                    if slot.is_none() {
                        *slot = Some(health);
                        None
                    } else {
                        Some(health)
                    }
                };
                drop(rejected);
                return Poll::Pending;
            }
            Poll::Pending => return Poll::Pending,
        }
        self.physical_exit.store(true, Ordering::Release);
        body.input.public_name.take();
        if let Some(state) = body.private_state.as_ref() {
            match state.cleanup_retained(&body.staged_session) {
                Ok(false) => {}
                Ok(true) => return Poll::Pending,
                Err(error) => {
                    self.close_refusal
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .get_or_insert(error);
                    return Poll::Pending;
                }
            }
        }
        // Current may retain its original catalog mutation inventory after its
        // physical children exit. It still belongs to this same Source.
        // The exact same Map has received the aggregate before provider_exited,
        // but its generation can retire when the last lease disappears. Keep
        // THIS Source/lease in the existing Root residual until disposed; never
        // use current-generation presence as an independent owner or add a cycle.
        if let Some(handle) = body.handle.as_ref() {
            match body.staged_session.cleanup_responsibility(handle) {
                Ok(novarocks_connector_api::connector::ConnectorMetadataCleanupResponsibility::Disposed) => {
                    Poll::Ready(())
                }
                Ok(novarocks_connector_api::connector::ConnectorMetadataCleanupResponsibility::Retained) => {
                    Poll::Pending
                }
                Err(error) => {
                    let rejected = {
                        let mut slot = self.close_refusal.lock().unwrap_or_else(|p| p.into_inner());
                        if slot.is_none() {
                            *slot = Some(error);
                            None
                        } else {
                            Some(error)
                        }
                    };
                    drop(rejected);
                    Poll::Pending
                }
            }
        } else if matches!(
            body.stage_result.as_ref(),
            Some(Err(_))
                | Some(Ok(
                    ConnectorStagedCreatePrepareOutcome::CommitUnknown { .. }
                        | ConnectorStagedCreatePrepareOutcome::AppliedButUnusable { .. }
                ))
        ) {
            // No exact handle exists yet. The actual stage author retained its
            // StageUnknown/StageAppliedUnusable row; absence grants no disposal.
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    }
}

impl Body {
    async fn capture_name_absence(
        &mut self,
        name_capture: &Arc<CurrentMetadataCapture>,
    ) -> Result<bool, CreatePhaseFailure> {
        match name_capture
            .capture(
                &self.input.planning,
                &self.input.name_metadata_cpu,
                ConnectorTableObjectCaptureRequest {
                    table: self.table.clone(),
                    resolution: ConnectorTableResolution::StrictBaseTable,
                    selector: ConnectorTableObjectSelector::Current,
                    context: self.input.context.clone(),
                },
            )
            .await
        {
            Err(CaptureFailure::Provider(error))
                if error.kind() == novarocks_connector_types::ConnectorErrorKind::NotFound =>
            {
                Ok(true)
            }
            Err(error) => Err(error.into_application().into()),
            Ok(binding) if binding.metadata.identity == self.table => Ok(false),
            Ok(_) => Err(invalid("CREATE name observation returned another target").into()),
        }
    }

    async fn prepare(
        &mut self,
        name_capture: &Arc<CurrentMetadataCapture>,
    ) -> Result<(), CreatePhaseFailure> {
        if self.management.is_some() {
            return Err(invalid("CREATE management was already requested").into());
        }
        if let Some(replacement) = self.input.replacement.clone() {
            return self.prepare_replacement(&replacement).await;
        }
        let entrance = self.entrance.clone();
        if let Some(effect) = entrance.unresolved_named_drop(&self.catalog, &self.table)
            && self.capture_name_absence(name_capture).await?
        {
            entrance.observe_named_drop_absence(&self.catalog, &self.table, effect);
        }
        let cancellation = self.input.cancellation.clone();
        let admission = entrance
            .acquire_create_async(
                ManagementRequest::for_create_intent(
                    self.intent.clone(),
                    EffectScope::CATALOG_AND_OBJECT_DELETION,
                ),
                async move {
                    let _ = cancellation.cancelled().await;
                },
            )
            .await;
        self.management = Some(match admission {
            Ok(ManagementCreateAdmission::Ready(admission)) => Ok(admission),
            Ok(ManagementCreateAdmission::ObserveName(obligation)) => {
                if obligation.target().table() != &self.table {
                    return Err(invalid("CREATE name observation changed catalog or target").into());
                }
                if self.capture_name_absence(name_capture).await? {
                    obligation.admit_after_observed_absence()
                } else {
                    Err(ManagementAdmissionError::TargetAlreadyExists)
                }
            }
            Err(error) => Err(error),
        });
        self.management
            .as_ref()
            .unwrap()
            .as_ref()
            .map_err(|error| {
                if error.is_retryable_name_admission() {
                    return CreatePhaseFailure::name_admission(*error);
                }
                MvApplicationError::new(
                    if matches!(
                        error,
                        ManagementAdmissionError::Cancelled | ManagementAdmissionError::Stopping
                    ) {
                        MvApplicationErrorKind::ShutdownCancelled
                    } else {
                        MvApplicationErrorKind::Engine
                    },
                    format!("admit CREATE: {error}"),
                )
                .into()
            })?;
        self.admission = Some(
            self.document_storage
                .admit_management(
                    ConnectorDocumentManagementAdmissionRequest::try_new(
                        self.document_storage.owner().clone(),
                        self.catalog.clone(),
                        self.operation,
                        self.table.clone(),
                        None,
                        ConnectorDocumentManagementOperation::Create,
                        self.input.context.clone(),
                    )
                    .map_err(provider)?,
                )
                .map_err(provider)?,
        );
        Ok(())
    }
    async fn cpu(&mut self, input: CreatePublicationInput) -> Result<(), CreatePhaseFailure> {
        self.cpu_result = None;
        self.input
            .cpu
            .install_activation(MvWriteActivationOriginal::new(
                MvWriteActivationRequest::Create(input),
            ))
            .map_err(|_| invalid("CREATE CPU original receiving is occupied"))?;
        poll_fn(|cx| self.input.cpu.poll_ready(cx))
            .await
            .map_err(turn_failure)?;
        self.input
            .cpu
            .activation_original()
            .take_output_in(&mut self.cpu_result)
            .map_err(invalid)?;
        self.input.cpu.retire_transferred().map_err(invalid)?;
        match self.cpu_result.as_ref().unwrap() {
            Ok(_) => Ok(()),
            Err(error) => Err(error.clone().into()),
        }
    }
    async fn stage(&mut self, state: &State) -> Result<(), CreatePhaseFailure> {
        if let Some(replacement) = self.input.replacement.clone() {
            return self.prepare_replacement_storage(state, &replacement).await;
        }
        if self.request.is_some() || self.stage_result.is_some() || self.handle.is_some() {
            return Err(invalid("CREATE stage was already requested").into());
        }
        self.cpu(CreatePublicationInput::StageDeclarations {
            plan: self.input.plan.clone(),
        })
        .await?;
        if !matches!(
            self.cpu_result.as_ref(),
            Some(Ok(MvWriteActivationOutput::Create(output)))
                if matches!(output.as_ref(), CreatePublicationOutput::StageDeclarations { .. })
        ) {
            return Err(invalid("CREATE declaration turn returned another output").into());
        }
        let Some(Ok(MvWriteActivationOutput::Create(output))) = self.cpu_result.take() else {
            unreachable!()
        };
        let CreatePublicationOutput::StageDeclarations {
            columns,
            storage,
            application_properties,
        } = *output
        else {
            unreachable!()
        };
        let publication = LakePublicationId::try_from_uuid(self.input.operation_id)
            .map_err(|error| invalid(error.to_string()))?;
        let admission = self
            .admission
            .as_ref()
            .ok_or_else(|| invalid("CREATE management admission is absent"))?
            .clone();
        let request = self
            .staged_session
            .prepare_document_managed_typed_request(
                publication,
                self.operation,
                self.table.clone(),
                columns,
                storage.stateless_output_declarations,
                storage.visible_partition_sources,
                storage.properties,
                application_properties,
                CreatePolicy::FailIfExists,
                admission,
                self.input.context.clone(),
            )
            .map_err(provider)?;
        self.request = Some(request);
        self.management_mut()?
            .mark_create_intent_send_possible(super::now_management_timestamp().map_err(invalid)?)
            .map_err(|e| invalid(format!("record CREATE intent: {e:?}")))?;
        let result = self
            .staged_session
            .prepare_async(self.request.as_ref().unwrap().clone(), &state.stage_raw)
            .await;
        self.stage_result = Some(result);
        match self.stage_result.as_ref().unwrap() {
            Ok(ConnectorStagedCreatePrepareOutcome::Prepared { handle, .. }) => {
                self.handle = Some(handle.clone());
                Ok(())
            }
            Ok(
                ConnectorStagedCreatePrepareOutcome::Conflict { failure }
                | ConnectorStagedCreatePrepareOutcome::KnownUncommitted { failure },
            ) => {
                let error = mutation(MvApplicationErrorKind::Engine, failure);
                self.record_terminal(EffectDisposition::KnownUncommitted)?;
                Err(error.into())
            }
            Ok(ConnectorStagedCreatePrepareOutcome::CommitUnknown { failure, .. }) => {
                let error = mutation(MvApplicationErrorKind::CommitUnknown, failure);
                self.record_terminal(EffectDisposition::CommitUnknown)?;
                Err(error.into())
            }
            Ok(ConnectorStagedCreatePrepareOutcome::AppliedButUnusable { .. }) => {
                self.record_terminal(EffectDisposition::CommitUnknown)?;
                Err(MvApplicationError::new(
                    MvApplicationErrorKind::CommitUnknown,
                    "CREATE stage was applied but is unusable; its original responsibility is retained",
                ).into())
            }
            Err(error) => {
                let error = MvApplicationError::from_connector(
                    MvApplicationErrorKind::CommitUnknown,
                    error.clone(),
                );
                self.record_terminal(EffectDisposition::CommitUnknown)?;
                Err(error.into())
            }
        }
    }
    async fn publish(&mut self, state: &State) -> Result<(), CreatePhaseFailure> {
        if let Some(replacement) = self.input.replacement.clone() {
            self.publish_replacement_storage(state, &replacement)
                .await?;
            return self.publish_public_view(state).await;
        }
        if self.publication.is_some() {
            return Err(invalid("CREATE publication was already requested").into());
        }
        let handle = self
            .handle
            .as_ref()
            .ok_or_else(|| invalid("CREATE has no staged target"))?
            .clone();
        let aggregate_state = match (
            &self.input.plan.aggregate_state_layout,
            &mut self.private_state,
        ) {
            (Some(layout), Some(child)) => {
                let storage = handle
                    .document_target()
                    .ok_or_else(|| invalid("CREATE has no staged result identity"))?;
                Some(
                    child
                        .create(
                            &private_aggregate_create::PrivateAggregateCreateInput {
                                host: self.input.ports.typed_connector_control(),
                                planning: &self.input.planning,
                                origin: LakePublicationId::try_from_uuid(self.input.operation_id)
                                    .map_err(|error| invalid(error.to_string()))?,
                                context: &self.input.context,
                                result_table: storage.target(),
                                result_object: storage.object_id(),
                            },
                            &self.staged_session,
                            &self.document_storage,
                            layout,
                            &state.aggregate_create,
                        )
                        .await?,
                )
            }
            (None, None) => None,
            _ => {
                return Err(
                    invalid("CREATE aggregate state source differs from its layout").into(),
                );
            }
        };
        self.created_aggregate_state = aggregate_state.as_ref().map(|state| state.binding.clone());
        self.cpu(CreatePublicationInput::Publication {
            plan: self.input.plan.clone(),
            storage_observation: self.input.ports.storage_observation_port(),
            seed: self.input.seed.clone(),
            staged: self.staged_session.clone(),
            handle: handle.clone(),
            admission: self.admission.as_ref().unwrap().clone(),
            aggregate_state,
            context: self.input.context.clone(),
        })
        .await?;
        if !matches!(
            self.cpu_result.as_ref(),
            Some(Ok(MvWriteActivationOutput::Create(output)))
                if matches!(output.as_ref(), CreatePublicationOutput::Publication { .. })
        ) {
            return Err(invalid("CREATE publication turn returned another output").into());
        }
        let Some(Ok(MvWriteActivationOutput::Create(output))) = self.cpu_result.take() else {
            unreachable!()
        };
        let CreatePublicationOutput::Publication {
            begin,
            intent,
            documents,
        } = *output
        else {
            unreachable!()
        };
        self.keyed = Some(intent);
        self.documents = Some(documents);
        let host = self.input.ports.typed_connector_control().clone();
        if let Err(error) = self
            .empty
            .seal(
                &host,
                &self.input.planning,
                &self.staged_session,
                &handle,
                begin,
            )
            .await
        {
            let kind = if self.empty.allows_staged_abort() {
                MvApplicationErrorKind::Engine
            } else {
                self.record_terminal(EffectDisposition::CommitUnknown)?;
                MvApplicationErrorKind::CommitUnknown
            };
            return Err(MvApplicationError::from_connector(kind, error).into());
        }
        let proof = self
            .empty
            .proof()
            .ok_or_else(|| invalid("CREATE empty write has no original proof"))?
            .clone();
        // The caller-owned receiving installs the strong Provider Source
        // before any original publish Future can be polled.
        self.publication = Some(
            self.staged_session
                .begin_publish_original(
                    ConnectorStagedCreatePublishRequest {
                        operation_id: self.operation,
                        handle,
                        write: proof,
                        payload: ConnectorStagedCreatePublicationPayload::KeyedDocuments(
                            self.keyed.as_ref().unwrap().clone(),
                        ),
                        context: self.input.context.clone(),
                    },
                    &state.publication,
                )
                .map_err(provider)?,
        );
        let result = poll_fn(|cx| self.publication.as_mut().unwrap().poll_result(cx)).await;
        self.publication_result = Some(result);
        // Only these small immutable receipts/failures are cloned. All unique
        // stage/session/input/Provider custody remains in its original fields.
        match self.publication_result.as_ref().unwrap().clone() {
            Ok(ConnectorStagedCreatePublishOutcome::Applied { finalization, .. }) => {
                self.record_applied_terminal().map_err(committed_failure)?;
                match finalization {
                    ExternalMutationFinalization::Complete => self.publish_public_view(state).await,
                    ExternalMutationFinalization::Failed(failure) => Err(mutation(
                        MvApplicationErrorKind::KnownCommittedFinalizeFailed,
                        &failure,
                    )
                    .into()),
                }
            }
            // The product's explicit NoOp verdict decides Ack/FailIfExists.
            // It cannot borrow a created target, Current, or a delete right.
            Ok(ConnectorStagedCreatePublishOutcome::NoOp { finalization, .. }) => {
                self.record_terminal(EffectDisposition::KnownUncommitted)?;
                match finalization {
                    ExternalMutationFinalization::Complete => Ok(()),
                    ExternalMutationFinalization::Failed(failure) => {
                        Err(mutation(MvApplicationErrorKind::Engine, &failure).into())
                    }
                }
            }
            Ok(
                ConnectorStagedCreatePublishOutcome::Conflict { failure, .. }
                | ConnectorStagedCreatePublishOutcome::KnownUncommitted { failure, .. },
            ) => Err(mutation(MvApplicationErrorKind::Engine, &failure).into()),
            Ok(ConnectorStagedCreatePublishOutcome::CommitUnknown { failure, evidence }) => {
                let observed = self
                    .staged_session
                    .adjudicate_publication_async(
                        ConnectorStagedCreatePublicationAdjudicationRequest {
                            target_operation_id: self
                                .handle
                                .as_ref()
                                .expect("original CREATE stage")
                                .operation_id(),
                            evidence,
                            context: self.input.context.clone().after_external_effect(),
                        },
                        &state.adjudication_raw,
                    )
                    .await;
                if let Ok(ConnectorStagedCreatePublicationAdjudicationOutcome::Published {
                    receipt,
                    finalization,
                }) = observed
                {
                    let target = self.exact_staged_target()?;
                    self.management_mut()?
                        .late_bind_create_target(target)
                        .map_err(|e| invalid(format!("bind observed CREATE name: {e}")))?;
                    self.management_mut()?
                        .observe_applied_create_name(&receipt)
                        .map_err(|e| invalid(format!("settle observed CREATE name: {e}")))?;
                    *state
                        .observed_create_receipt
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(receipt);
                    self.terminal = Some(Ok(()));
                    return match finalization {
                        ExternalMutationFinalization::Complete => {
                            self.publish_public_view(state).await
                        }
                        ExternalMutationFinalization::Failed(failure) => Err(mutation(
                            MvApplicationErrorKind::KnownCommittedFinalizeFailed,
                            &failure,
                        )
                        .into()),
                    };
                }
                self.record_terminal(EffectDisposition::CommitUnknown)?;
                Err(mutation(MvApplicationErrorKind::CommitUnknown, &failure).into())
            }
            Err(error) => {
                let observation = state.publication.observation();
                let kind = if observation.applied_receipt().is_some() {
                    MvApplicationErrorKind::KnownCommittedFinalizeFailed
                } else if observation.confirmed_not_sent() {
                    MvApplicationErrorKind::Engine
                } else {
                    MvApplicationErrorKind::CommitUnknown
                };
                if kind == MvApplicationErrorKind::CommitUnknown {
                    self.record_terminal(EffectDisposition::CommitUnknown)?;
                }
                Err(MvApplicationError::from_connector(kind, error).into())
            }
        }
    }
    async fn publish_public_view(&mut self, state: &State) -> Result<(), CreatePhaseFailure> {
        let Some(public) = self.input.public.clone() else {
            return Ok(());
        };
        let lease = self
            .input
            .planning
            .derive_mutation_lease()
            .map_err(provider)?;
        let submission = lease
            .execute_async_in(
                public.request(
                    &self.input.planning,
                    self.operation,
                    self.input.context.clone(),
                ),
                &state.public_view,
            )
            .await;
        let (outcome, provider_call_started) = {
            let observation = state.public_view.observation();
            (
                observation
                    .validated_outcome()
                    .map(|result| result.cloned().map_err(Clone::clone)),
                observation.provider_call_started(),
            )
        };
        let current = match outcome {
            Some(Ok(ExternalMutationOutcome::KnownCommitted {
                effect,
                receipt,
                finalization: ExternalMutationFinalization::Complete,
                ..
            })) if effect == ExternalMutationEffect::Applied || public.replaces_existing() => {
                match public.verify_receipt(&receipt) {
                    Ok(current) => current,
                    Err(error) => {
                        if !public.replaces_existing()
                            && let Some(Ok(unexpected)) = receipt.committed_view()
                            && &unexpected.identity == public.identity()
                            && self.compensate_created_view(state, unexpected).await
                        {
                            self.compensate_created_storage(state).await;
                        }
                        return Err(MvApplicationError::from_connector(
                            MvApplicationErrorKind::KnownCommittedFinalizeFailed,
                            error,
                        )
                        .into());
                    }
                }
            }
            Some(Ok(ExternalMutationOutcome::KnownCommitted {
                finalization: ExternalMutationFinalization::Failed(failure),
                ..
            })) => {
                return Err(mutation(
                    MvApplicationErrorKind::KnownCommittedFinalizeFailed,
                    &failure,
                )
                .into());
            }
            Some(Ok(ExternalMutationOutcome::KnownUncommitted { failure, .. })) => {
                if !public.replaces_existing() {
                    self.compensate_created_storage(state).await;
                }
                return Err(mutation(
                    MvApplicationErrorKind::KnownCommittedFinalizeFailed,
                    &failure,
                )
                .into());
            }
            Some(Ok(ExternalMutationOutcome::CommitUnknown { failure, .. })) => {
                if public.replaces_existing() {
                    return Err(mutation(MvApplicationErrorKind::CommitUnknown, &failure).into());
                }
                let context = self.input.context.clone().after_external_effect();
                let capability = self
                    .input
                    .planning
                    .binding()
                    .view_metadata()
                    .ok_or_else(|| invalid("CREATE lost the original View capability"))?;
                match capability
                    .current_view(novarocks_connector_api::connector::ConnectorViewRequest {
                        view: public.identity().clone(),
                        context,
                    })
                    .await
                {
                    Ok(Some(current)) if public.verify_observation(&current).is_ok() => current,
                    _ => {
                        return Err(
                            mutation(MvApplicationErrorKind::CommitUnknown, &failure).into()
                        );
                    }
                }
            }
            _ => {
                let kind = if provider_call_started {
                    MvApplicationErrorKind::CommitUnknown
                } else {
                    if !public.replaces_existing() {
                        self.compensate_created_storage(state).await;
                    }
                    MvApplicationErrorKind::KnownCommittedFinalizeFailed
                };
                let error = submission.err().unwrap_or_else(|| {
                    ConnectorError::new(
                        novarocks_connector_types::ConnectorErrorKind::Internal,
                        "CREATE returned no exact public view outcome",
                    )
                });
                return Err(MvApplicationError::from_connector(kind, error).into());
            }
        };
        self.committed_public_view = Some(current);
        Ok(())
    }

    async fn compensate_created_view(
        &mut self,
        state: &State,
        unexpected: &novarocks_connector_types::ConnectorCurrentView,
    ) -> bool {
        let context = self.create_compensation_context(state);
        let operation = ConnectorCatalogMutationOperation::MaterializedView(
            ConnectorMaterializedViewMutation::CompensateCreate {
                view: unexpected.identity.clone(),
                expected_uuid: unexpected.version.uuid,
            },
        );
        let result = async {
            Self::apply_create_compensation(
                &self.input.planning,
                operation,
                context.clone(),
                &state.view_compensation,
            )
            .await?;
            let capability = self
                .input
                .planning
                .binding()
                .view_metadata()
                .ok_or_else(|| invalid("CREATE lost the original View capability"))?;
            let current = capability
                .current_view(ConnectorViewRequest {
                    view: unexpected.identity.clone(),
                    context,
                })
                .await
                .map_err(provider)?;
            Ok::<_, MvApplicationError>(
                current.is_none_or(|current| current.version.uuid != unexpected.version.uuid),
            )
        }
        .await;
        match result {
            Ok(removed) => removed,
            Err(error) => {
                tracing::warn!(view = ?unexpected.identity, %error, "Failed to compensate the original MV view CREATE");
                false
            }
        }
    }

    async fn compensate_created_storage(&mut self, state: &State) {
        let Some(keyed) = &self.keyed else {
            return;
        };
        let Some(root) = keyed.documents.roots.get(MV_RESULT_DOCUMENT_OWNER).copied() else {
            return;
        };
        let target = &keyed.target;
        let context = self.create_compensation_context(state);
        let result = async {
            let operation = self
                .document_storage
                .prepare_mv_table_purge(
                    target.target().clone(),
                    target.object_id().clone(),
                    ConnectorMvTablePurgeCondition::ManagedResult(root),
                )
                .map_err(provider)?;
            Self::apply_create_compensation(
                &self.input.planning,
                operation,
                context.clone(),
                &state.result_compensation,
            )
            .await
        }
        .await;
        if let Err(error) = result {
            tracing::warn!(table = ?target.target(), %error, "Failed to compensate the original MV result table CREATE");
            return;
        }
        let Some(binding) = &self.created_aggregate_state else {
            return;
        };
        let table = binding.state_table(target.target());
        let result = async {
            let object =
                ConnectorTableObjectId::try_new(bytes::Bytes::from(binding.table_uuid.to_string()))
                    .map_err(provider)?;
            let documents = novarocks_connector_api::connector::aggregate_state_create_documents(
                target.object_id(),
            )
            .map_err(provider)?;
            let slot = documents
                .slots
                .into_values()
                .next()
                .ok_or_else(|| invalid("Original aggregate create has no owner slot"))?;
            let operation = self
                .document_storage
                .prepare_mv_table_purge(
                    table.clone(),
                    object,
                    ConnectorMvTablePurgeCondition::ManagedAggregateOwner(ConnectorObservedSlot {
                        value: slot,
                        writer: None,
                    }),
                )
                .map_err(provider)?;
            Self::apply_create_compensation(
                &self.input.planning,
                operation,
                context,
                &state.aggregate_compensation,
            )
            .await
        }
        .await;
        if let Err(error) = result {
            tracing::warn!(?table, %error, "Failed to compensate the original MV aggregate state table CREATE");
        }
    }

    fn create_compensation_context(&self, state: &State) -> ConnectorRequestContext {
        state
            .publication
            .observation()
            .finalization_context()
            .and_then(Result::ok)
            .unwrap_or_else(|| self.input.context.clone().after_external_effect())
    }

    async fn apply_create_compensation(
        planning: &ConnectorControlPlanningPin,
        operation: ConnectorCatalogMutationOperation,
        context: ConnectorRequestContext,
        receiving: &ConnectorCatalogMutationReceiving,
    ) -> Result<(), MvApplicationError> {
        let lease = planning.derive_mutation_lease().map_err(provider)?;
        lease
            .execute_operation_async_in(
                ConnectorMutationOperationId::from_bytes(uuid::Uuid::now_v7().into_bytes()),
                operation,
                context,
                receiving,
            )
            .await
            .map_err(provider)?;
        match receiving.observation().validated_outcome() {
            Some(Ok(ExternalMutationOutcome::KnownCommitted {
                finalization: ExternalMutationFinalization::Complete,
                ..
            })) => Ok(()),
            Some(Ok(
                ExternalMutationOutcome::KnownCommitted {
                    finalization: ExternalMutationFinalization::Failed(failure),
                    ..
                }
                | ExternalMutationOutcome::KnownUncommitted { failure, .. }
                | ExternalMutationOutcome::CommitUnknown { failure, .. },
            )) => Err(mutation(
                MvApplicationErrorKind::KnownCommittedFinalizeFailed,
                failure,
            )),
            Some(Err(error)) => Err(provider(error.clone())),
            None => Err(invalid(
                "MV CREATE compensation did not return a terminal receipt",
            )),
        }
    }

    fn management_mut(&mut self) -> Result<&mut ManagementEntranceObligation, MvApplicationError> {
        self.management
            .as_mut()
            .and_then(|r| r.as_mut().ok())
            .ok_or_else(|| invalid("CREATE has no original management lease"))
    }
    fn record_terminal(
        &mut self,
        disposition: EffectDisposition,
    ) -> Result<(), CreatePhaseFailure> {
        if let Some(result) = &self.terminal {
            return result.clone();
        }
        let result = self
            .management_mut()?
            .record_terminal_in_place(disposition)
            .map_err(|e| {
                CreatePhaseFailure::from(invalid(format!("record CREATE terminal: {e:?}")))
            });
        self.terminal = Some(result.clone());
        result
    }
    fn exact_staged_target(&self) -> Result<ManagedMvTarget, CreatePhaseFailure> {
        let object = self
            .handle
            .as_ref()
            .and_then(|handle| handle.document_target())
            .ok_or_else(|| invalid("applied CREATE has no exact object"))?
            .object_id()
            .clone();
        ManagedMvTarget::try_new(self.catalog.clone(), self.table.clone(), object)
            .map_err(|error| invalid(format!("bind CREATE actual target: {error:?}")).into())
    }
    fn record_applied_terminal(&mut self) -> Result<(), CreatePhaseFailure> {
        if let Some(result) = &self.terminal {
            return result.clone();
        }
        let target = self.exact_staged_target()?;
        self.management_mut()?
            .late_bind_create_target(target)
            .map_err(|e| invalid(format!("late bind CREATE responsibility: {e:?}")))?;
        self.record_terminal(EffectDisposition::KnownCommitted)
    }
    async fn abort(&mut self, state: &State) -> Result<(), CreatePhaseFailure> {
        if self.input.replacement.is_some() {
            return Ok(());
        }
        if state.publication.observation().applied_receipt().is_some()
            || state
                .observed_create_receipt
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .is_some()
        {
            return Err(invalid("an applied CREATE cannot abort its original stage").into());
        }
        if self.abort_result.is_some() {
            return Err(invalid("CREATE abort was already requested").into());
        }
        match self.publication_result.as_ref() {
            Some(Ok(
                ConnectorStagedCreatePublishOutcome::Conflict { .. }
                | ConnectorStagedCreatePublishOutcome::KnownUncommitted { .. },
            )) => {}
            Some(Err(_)) if state.publication.observation().confirmed_not_sent() => {}
            None if self.publication.is_none() && self.empty.allows_staged_abort() => {}
            _ => {
                return Err(
                    invalid("CREATE stage has no original KnownUncommitted abort proof").into(),
                );
            }
        }
        let handle = self
            .handle
            .as_ref()
            .ok_or_else(|| invalid("CREATE abort has no stage"))?
            .clone();
        self.abort_result = Some(
            self.staged_session
                .abort_async(
                    ConnectorStagedCreateAbortRequest {
                        operation_id: self.operation,
                        handle,
                        write: self.empty.proof().cloned(),
                        context: self.input.context.clone(),
                    },
                    &state.abort_raw,
                )
                .await,
        );
        match self.abort_result.as_ref().unwrap().clone() {
            Ok(ConnectorStagedCreateAbortOutcome::Aborted { finalization, .. }) => {
                self.record_terminal(EffectDisposition::KnownUncommitted)?;
                match finalization {
                    ExternalMutationFinalization::Complete => Ok(()),
                    ExternalMutationFinalization::Failed(failure) => {
                        Err(mutation(MvApplicationErrorKind::Engine, &failure).into())
                    }
                }
            }
            Ok(ConnectorStagedCreateAbortOutcome::KnownUncommitted { failure }) => {
                Err(mutation(MvApplicationErrorKind::Engine, &failure).into())
            }
            Ok(ConnectorStagedCreateAbortOutcome::CommitUnknown { failure, .. }) => {
                self.record_terminal(EffectDisposition::CommitUnknown)?;
                Err(mutation(MvApplicationErrorKind::CommitUnknown, &failure).into())
            }
            Err(error) => {
                self.record_terminal(EffectDisposition::CommitUnknown)?;
                Err(provider(error).into())
            }
        }
    }
    async fn project(&mut self, state: &State) -> Result<(), CreatePhaseFailure> {
        let observed_publication = state
            .observed_create_receipt
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_some();
        let observation = state.publication.observation();
        let replacement = self.input.replacement.is_some();
        if !observed_publication && !replacement {
            let needed = observation
                .needed_committed()
                .ok_or_else(|| invalid("CREATE Current requires actual Needed"))?;
            if needed.effect != ExternalMutationEffect::Applied
                || observation.applied_receipt().is_none()
            {
                return Err(invalid("CREATE NoOp or Unknown cannot install Current").into());
            }
        }
        if !replacement {
            self.record_applied_terminal().map_err(committed_failure)?;
        }
        let context = if observed_publication || replacement {
            // Adjudication proves publication. Its subsequent Current read
            // uses the original live business scope.
            self.input.context.clone().after_external_effect()
        } else {
            observation
                .finalization_context()
                .ok_or_else(|| invalid("CREATE has no original finite finalization Context"))?
                .map_err(provider)?
        };
        let project = self
            .project
            .as_ref()
            .ok_or_else(|| invalid("CREATE Current has no original observation borrower"))?;
        let view = self
            .input
            .ports
            .readiness()
            .in_requests(project.requests.clone());
        let result = super::install_created_current_projection_async_in(
            &self.entrance,
            &view,
            self.input.ports.connector_control(),
            self.catalog.clone(),
            MvTarget::from_parts(
                Some(self.table.instance_id.as_str()),
                &self.table.namespace,
                &self.table.table,
            ),
            self.input.operation_id,
            context,
            &project.metadata_cpu,
            &state.current,
            self.committed_public_view.as_ref(),
        )
        .await;
        match result {
            Ok(()) => {
                self.projected = true;
                Ok(())
            }
            Err(error) => {
                let mut failure = MvApplicationError::new(
                    MvApplicationErrorKind::KnownCommittedFinalizeFailed,
                    error.to_string(),
                );
                if let Some(cause) = error.original_failure() {
                    failure = failure.with_original_failure(cause.clone())
                }
                Err(failure.into())
            }
        }
    }
    fn register(&self) -> Result<(), CreatePhaseFailure> {
        if !self.projected {
            return Err(
                invalid("CREATE registration precedes its actual Current installation").into(),
            );
        }
        // The existing registration author only confirms that the catalog's
        // current generation is published; it does not mutate a table cache.
        let instance =
            novarocks_connector_types::ConnectorInstanceId::parse(&self.input.plan.target.catalog)
                .map_err(|e| invalid(e.to_string()))?;
        novarocks_connector_api::connector::ConnectorControlResolver::acquire_current(
            self.input.ports.connector_control(),
            &instance,
        )
        .map(|_| ())
        .map_err(|e| provider(e).into())
    }
}
fn invalid(message: impl Into<String>) -> MvApplicationError {
    MvApplicationError::new(MvApplicationErrorKind::InvalidRequest, message)
}
fn provider(error: ConnectorError) -> MvApplicationError {
    MvApplicationError::from_connector(MvApplicationErrorKind::Engine, error)
}
fn mutation(
    kind: MvApplicationErrorKind,
    failure: &ConnectorMutationFailure,
) -> MvApplicationError {
    if let Some(error) = failure.connector_source() {
        MvApplicationError::from_connector(kind, error.clone())
    } else {
        let cause = SharedFailureCause::new(failure.clone());
        MvApplicationError::new(kind, cause.detail()).with_original_failure(cause)
    }
}
fn turn_failure(error: MvTurnFailure) -> CreatePhaseFailure {
    match error {
        MvTurnFailure::Admission(error) => {
            let cause = SharedFailureCause::new(error);
            CreatePhaseFailure {
                service: QueryServiceError::from_failure_cause(cause),
                domain: None,
            }
        }
        MvTurnFailure::Cpu(error) => CreatePhaseFailure {
            service: QueryServiceError::from_execution_failure((*error).clone()),
            domain: None,
        },
        MvTurnFailure::Health(_) => CreatePhaseFailure {
            service: QueryServiceError::new(
                QueryServiceErrorKind::Internal,
                "CREATE CPU original exit is unproven",
            ),
            domain: None,
        },
    }
}

fn committed_failure(error: CreatePhaseFailure) -> CreatePhaseFailure {
    let Some(domain) = error.domain else {
        return error;
    };
    let mut known = MvApplicationError::new(
        MvApplicationErrorKind::KnownCommittedFinalizeFailed,
        domain.message(),
    )
    .with_compile_control(domain.compile_control_error())
    .with_analyze_error(domain.analyze_error().cloned());
    if let Some(cause) = domain.original_failure() {
        known = known.with_original_failure(cause.clone())
    }
    known.into()
}

#[cfg(test)]
mod original_call_tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    // Exercise the actual header/loan/Drop author only. This fixture has no
    // Body and grants no Root, Provider, CPU, management or publication rights.
    struct Probe {
        state: Arc<State>,
        ready: Arc<AtomicBool>,
        dropped: Arc<AtomicUsize>,
        panic_on_drop: bool,
    }
    impl Future for Probe {
        type Output = ();
        fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            if !self.ready.load(Ordering::Acquire) {
                return Poll::Pending;
            }
            *self.state.response.lock().unwrap() =
                Some(Err(invalid("original probe result").into()));
            Poll::Ready(())
        }
    }
    #[derive(Debug)]
    struct ActualDropPanic;
    impl Drop for Probe {
        fn drop(&mut self) {
            assert!(
                self.state.response.lock().unwrap().is_some(),
                "actual result precedes original Drop"
            );
            self.dropped.fetch_add(1, Ordering::SeqCst);
            if self.panic_on_drop {
                std::panic::panic_any(ActualDropPanic)
            }
        }
    }
    fn fixture(panic_on_drop: bool) -> (Arc<CreateOriginal>, Arc<AtomicBool>, Arc<AtomicUsize>) {
        let state = Arc::new(State {
            body: Mutex::new(None),
            response: Mutex::new(None),
            publication: ConnectorStagedCreatePublicationReceiving::default(),
            aggregate_create: PrivateAggregateCreateReceiving::default(),
            stage_raw: Mutex::new(None),
            abort_raw: Mutex::new(None),
            public_view: ConnectorCatalogMutationReceiving::new(),
            view_compensation: ConnectorCatalogMutationReceiving::new(),
            result_compensation: ConnectorCatalogMutationReceiving::new(),
            aggregate_compensation: ConnectorCatalogMutationReceiving::new(),
            reset: ConnectorCatalogMutationReceiving::new(),
            reset_committed: AtomicBool::new(false),
            current: CurrentProjectionCapture::new(),
            adjudication_raw: Mutex::new(None),
            observed_create_receipt: Mutex::new(None),
            name_capture: new_current_metadata_capture(),
        });
        let ready = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicUsize::new(0));
        let future: OriginalFuture = Box::pin(Probe {
            state: state.clone(),
            ready: ready.clone(),
            dropped: dropped.clone(),
            panic_on_drop,
        });
        (
            Arc::new(CreateOriginal {
                state,
                call: Mutex::new(OriginalCall {
                    future: Some(ManuallyDrop::new(future)),
                    phase: Some(Phase::Prepare),
                    ..Default::default()
                }),
                health: StatementBackendHealthFailure::actual_exit_unproven(
                    "probe original exit unproven",
                    Arc::new(OriginalExitUnproven),
                ),
                poisoned: AtomicBool::new(false),
                physical_exit: AtomicBool::new(false),
                physical_failure: Mutex::new(None),
                close_refusal: Mutex::new(None),
            }),
            ready,
            dropped,
        )
    }
    #[test]
    fn dropping_phase_borrower_keeps_original_input_until_normal_actual_drop() {
        let (source, ready, dropped) = fixture(false);
        let mut borrower = CreatePhaseFuture {
            source: source.clone(),
        };
        let mut cx = Context::from_waker(std::task::Waker::noop());
        assert!(Pin::new(&mut borrower).poll(&mut cx).is_pending());
        drop(borrower);
        assert_eq!(dropped.load(Ordering::SeqCst), 0);
        assert!(source.state.response.lock().unwrap().is_none());
        ready.store(true, Ordering::Release);
        assert!(source.poll_progress(&mut cx).is_ready());
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
        let mut received = None;
        source.take_phase_result_in(&mut received).unwrap();
        assert!(received.unwrap().is_err());
        assert!(!source.poisoned.load(Ordering::Acquire));
        assert!(source.poll_progress(&mut cx).is_ready());
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
    }
    #[test]
    fn original_drop_panic_keeps_received_cause_and_prevents_repoll_or_second_drop() {
        let (source, ready, dropped) = fixture(true);
        ready.store(true, Ordering::Release);
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            source.poll_progress(&mut cx)
        }))
        .unwrap_err();
        assert!(panic.is::<ActualDropPanic>());
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
        assert!(
            source
                .state
                .response
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .is_err()
        );
        assert!(source.local_health_failure().is_some());
        assert!(source.poll_closed(&mut cx).is_pending());
        assert!(source.poll_progress(&mut cx).is_pending());
        let mut received = None;
        assert!(source.take_phase_result_in(&mut received).is_err());
        assert!(received.is_none());
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
    }
}

#[cfg(test)]
mod original_stage_tests {
    use super::*;
    use crate::mv::domain::test_admission::{AdmittingManagement, catalog_properties};
    use crate::query_execution::{
        internal_consumer::domain_cpu::root_action_tests::{bind, root_control},
        internal_result_cpu::InternalResultCpuOwner,
        mv_assembly::refresh_preparation::io_gate::{
            MvRefreshPreparationIo, MvRefreshPreparationServices,
        },
    };
    use crate::wake::StatusIntakeWake;
    use bytes::Bytes;
    use novarocks_connector_api::connector::*;
    use novarocks_connector_types::{
        CatalogVersion, ConnectorErrorKind, ConnectorInstanceDescriptor, ConnectorInstanceId,
        ConnectorProviderBindingKey, ConnectorReadSelector, ConnectorTablePlanningFacts,
        ProviderBindingEpoch,
    };
    use novarocks_mv::management::{DeploymentOwner, MvManagementPhase, ProcessIncarnation};
    use novarocks_sql::column_value_type::ColumnValueType;
    use novarocks_state_store::{
        StateStoreExecutionContext, StateStoreExecutionFailure, StateStoreReadExecution,
    };
    use novarocks_workload_control::{
        WorkClass, WorkRequest, WorkloadControl,
        joint_admission::{JointProgress, JointProgressDriver},
    };
    use std::{
        collections::BTreeMap,
        sync::atomic::AtomicUsize,
        time::{Duration, Instant},
    };

    struct NoRepositoryIo;
    impl StateStoreReadExecution for NoRepositoryIo {
        fn read_transaction_context(
            &self,
        ) -> Result<StateStoreExecutionContext, StateStoreExecutionFailure> {
            panic!("CREATE staging does not perform a repository read");
        }
    }
    impl StateStoreExecutionRequests for NoRepositoryIo {
        fn write_operation_context(
            &self,
        ) -> Result<StateStoreExecutionContext, StateStoreExecutionFailure> {
            panic!("CREATE staging does not perform a repository write");
        }
    }
    #[derive(Default)]
    struct Wake(futures::task::AtomicWaker);
    impl std::fmt::Debug for Wake {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("CreateStageWake")
        }
    }
    impl StatusIntakeWake for Wake {
        fn wake(&self) {
            self.0.wake();
        }
    }
    async fn with_driver<F: Future>(
        control: &WorkloadControl,
        driver: &mut JointProgressDriver,
        future: F,
    ) -> F::Output {
        tokio::pin!(future);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match driver.step() {
                    JointProgress::More => tokio::task::yield_now().await,
                    JointProgress::Idle(revision) => tokio::select! {
                        biased;
                        result = &mut future => return result,
                        _ = control.wait_progress(revision) => {},
                    },
                }
            }
        })
        .await
        .expect("original CREATE stage/component watchdog")
    }

    struct RefusingStage {
        descriptor: ConnectorInstanceDescriptor,
        incarnation: ProviderBindingEpoch,
        entrance: Arc<ManagementEntrance>,
        mode: u8,
        prepares: Arc<AtomicUsize>,
    }
    impl ConnectorStagedCreate for RefusingStage {
        fn descriptor(&self) -> &ConnectorInstanceDescriptor {
            &self.descriptor
        }
        fn incarnation(&self) -> ProviderBindingEpoch {
            self.incarnation
        }
        fn prepare_async(
            &self,
            request: ConnectorStagedCreatePrepareRequest,
        ) -> Pin<
            Box<
                dyn Future<Output = Result<ConnectorStagedCreatePrepareOutcome, ConnectorError>>
                    + Send
                    + '_,
            >,
        > {
            Box::pin(async move {
                self.prepares.fetch_add(1, Ordering::SeqCst);
                assert_eq!(
                    self.entrance.management_phase(&request.table),
                    MvManagementPhase::AwaitingCreateBinding
                );
                let failure = ConnectorMutationFailure::new(
                    ConnectorMutationFailureKind::Internal,
                    "injected stage failure",
                );
                match self.mode {
                    0 => Ok(ConnectorStagedCreatePrepareOutcome::AppliedButUnusable {
                        receipt: ConnectorStagedCreateReceipt::try_new(
                            request.owner,
                            request.operation_id,
                            ConnectorStagedCreateReceiptPhase::Prepared,
                            ExternalMutationEffect::Applied,
                            Bytes::new(),
                        )
                        .unwrap(),
                        finalization: ExternalMutationFinalization::Failed(failure),
                    }),
                    1 => Err(ConnectorError::new(
                        ConnectorErrorKind::Unavailable,
                        "injected provider call failure",
                    )),
                    2 => Ok(ConnectorStagedCreatePrepareOutcome::Conflict { failure }),
                    3 => Ok(ConnectorStagedCreatePrepareOutcome::KnownUncommitted { failure }),
                    _ => unreachable!(),
                }
            })
        }
        fn prepare(
            &self,
            _: ConnectorStagedCreatePrepareRequest,
        ) -> Result<ConnectorStagedCreatePrepareOutcome, ConnectorError> {
            panic!("original CREATE must use prepare_async");
        }
        fn plan_write(
            &self,
            _: ConnectorStagedWritePlanningRequest,
        ) -> Result<ConnectorStagedWritePlanningBinding, ConnectorError> {
            panic!("failed stage cannot plan writes");
        }
        fn bind_write(
            &self,
            _: ConnectorStagedTableHandle,
            _: ConnectorStagedWriteProof,
        ) -> Result<(), ConnectorError> {
            panic!("failed stage cannot bind writes");
        }
        fn publish(
            &self,
            _: ConnectorStagedCreatePublishRequest,
        ) -> Result<ConnectorStagedCreatePublishOutcome, ConnectorError> {
            panic!("failed stage cannot publish");
        }
        fn abort(
            &self,
            _: ConnectorStagedCreateAbortRequest,
        ) -> Result<ConnectorStagedCreateAbortOutcome, ConnectorError> {
            panic!("failed stage cannot abort");
        }
        fn adjudicate_publication(
            &self,
            _: ConnectorStagedCreatePublicationAdjudicationRequest,
        ) -> Result<ConnectorStagedCreatePublicationAdjudicationOutcome, ConnectorError> {
            panic!("failed stage is not final publication");
        }
    }

    fn plan(
        context: &ConnectorRequestContext,
        binding: ConnectorProviderBindingKey,
    ) -> (Arc<IcebergMvCreatePlan>, Arc<MvCreateProjectionSeed>) {
        let sql = "SELECT id, count(*) AS n FROM iceberg.db.orders GROUP BY id";
        let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
        let statement = crate::mv::domain::application::MvCreateStatement {
            if_not_exists: false,
            replace: false,
            comment: None,
            policy: Default::default(),
            refresh: novarocks_mv::repository::InitialMvRefreshConfiguration::default(),
            select_sql: sql.into(),
            select_query: query,
            storage: crate::mv::domain::application::MvCreateStorage {
                target: crate::mv::domain::refresh::target::IcebergMvTarget {
                    catalog: binding.instance_id.as_str().into(),
                    namespace: "db".into(),
                    table: "new_mv".into(),
                },
                binding,
                properties: Arc::from([]),
            },
        };
        plan_from_statement(context, &statement, "iceberg", "db")
    }

    fn plan_from_statement(
        context: &ConnectorRequestContext,
        statement: &crate::mv::domain::application::MvCreateStatement,
        current_catalog: &str,
        current_database: &str,
    ) -> (Arc<IcebergMvCreatePlan>, Arc<MvCreateProjectionSeed>) {
        plan_from_statement_with_id_carrier(
            context,
            statement,
            current_catalog,
            current_database,
            arrow::datatypes::DataType::Int64,
        )
    }

    fn plan_from_statement_with_id_carrier(
        context: &ConnectorRequestContext,
        statement: &crate::mv::domain::application::MvCreateStatement,
        current_catalog: &str,
        current_database: &str,
        carrier: arrow::datatypes::DataType,
    ) -> (Arc<IcebergMvCreatePlan>, Arc<MvCreateProjectionSeed>) {
        use crate::mv::domain::iceberg_refresh::{
            finish_mv_create_preparation, prepare_mv_create_properties, prepare_mv_create_shape,
        };
        use novarocks_sql::compiler::{
            CatalogRelationFact, SqlCapturedCatalogPreparation, SqlCompileControl,
        };
        use novarocks_sql::planning::catalog::{
            ConnectorReadTableFacts, materialize_connector_read_table,
        };
        let source_type = match carrier {
            arrow::datatypes::DataType::Utf8 | arrow::datatypes::DataType::Utf8View => "string",
            arrow::datatypes::DataType::Int64 => "long",
            _ => panic!("unexpected test source carrier"),
        };
        let query = crate::mv::domain::analysis::canonicalize_iceberg_mv_select_query(
            &statement.select_query,
            Some(current_catalog),
            current_database,
        );
        let control = SqlCompileControl::unbounded();
        let preparation = SqlCapturedCatalogPreparation::try_new(
            query.clone(),
            Some(current_catalog),
            current_database,
            control.clone(),
        )
        .unwrap();
        let [need] = preparation.needs() else {
            panic!("one exact original relation");
        };
        let mut bindings = novarocks_sql::binding::SqlTableBindingAllocator::new_unique().unwrap();
        let table = materialize_connector_read_table(ConnectorReadTableFacts {
            catalog: current_catalog.into(),
            namespace: current_database.into(),
            table: "orders".into(),
            columns: vec![
                novarocks_catalog_types::schema::ColumnDef::from_value_type(
                    "id".into(),
                    novarocks_scalar_types::FunctionValueType::new(carrier.clone(), true),
                    None,
                )
                .unwrap(),
            ],
            iceberg_row_lineage_metadata_columns: Vec::new(),
            schema: Arc::new(arrow::datatypes::Schema::new(vec![
                arrow::datatypes::Field::new("id", carrier, true),
            ])),
            binding: bindings.allocate().unwrap(),
            selector: ConnectorReadSelector::Current,
            planning_facts: ConnectorTablePlanningFacts::empty(),
        })
        .unwrap();
        let fact = CatalogRelationFact::resolved(need, table.into_resolved_table()).unwrap();
        let captured = preparation.capture(&[fact]).unwrap();
        let analysis =
            crate::mv::domain::analysis_adapter::analyze_mv_select_with_captured_catalog(
                Some(current_catalog),
                &captured,
                current_database,
                &query,
                novarocks_sql::compiler::builtin_sql_function_catalog(),
                novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue(),
                crate::application::test_constant_policy(),
                control.clone(),
            )
            .unwrap();
        let shape = prepare_mv_create_shape(statement.storage.target.clone(), analysis).unwrap();
        let property = prepare_mv_create_properties(&shape, &control).unwrap();
        let persistence = shape
            .analysis
            .refresh_input
            .create_persistence_facts()
            .unwrap();
        let object_id =
            ConnectorTableObjectId::try_new(Bytes::from_static(b"orders-object")).unwrap();
        let exact = novarocks_connector_types::ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
            novarocks_connector_types::ConnectorProviderId::parse("iceberg").unwrap(),
            &object_id,
            Some(1),
        ).unwrap();
        let (persisted_object, _) =
            novarocks_mv::persistence::exact_revision::persist_exact_connector_revision(&exact)
                .unwrap();
        let data_format =
            novarocks_mv::persistence::codec::keyed::DataVersionFormat::from_issued_fact(
                exact.data_version(),
            )
            .unwrap();
        let observation = crate::mv::domain::storage_observation::source_schema_from_spi(
            novarocks_connector_api::connector::MvSourceSchemaObservation::try_new(
                ConnectorTableIdentity {
                    instance_id: ConnectorInstanceId::parse(current_catalog).unwrap(),
                    namespace: Arc::from(current_database),
                    table: Arc::from("orders"),
                },
                object_id,
                Bytes::from_static(b"schema-1"),
                novarocks_connector_api::connector::MvSourceFormatVersion::V3,
                Some(1),
                true,
                vec![
                    MvObservedSourceField::try_new(
                        Bytes::from_static(b"id-1"),
                        "id".into(),
                        novarocks_mv::persistence::test_support::fixture_type(source_type),
                        true,
                    )
                    .unwrap(),
                ],
                context,
            )
            .unwrap(),
            context,
        )
        .unwrap();
        use novarocks_mv::persistence::codec::{
            BindingDocument, BoundSourceNode, BoundSourcePath, SourceNodeKind,
        };
        use novarocks_mv::persistence::identity::FieldIdentity;
        let mut occurrence = novarocks_mv::persistence::test_support::relation(0, 1, "orders");
        occurrence.catalog_at_binding = current_catalog.to_string();
        occurrence.namespace_at_binding = current_database.to_string();
        occurrence.facts.object = Bytes::copy_from_slice(persisted_object.as_bytes());
        occurrence.object_id = persisted_object.clone();
        occurrence.data_version = data_format;
        occurrence.paths = vec![BoundSourcePath {
            nodes: vec![BoundSourceNode {
                field_id: FieldIdentity::try_new(b"id-1".to_vec()).unwrap(),
                name_at_binding: "id".into(),
                required: false,
                kind: SourceNodeKind::Scalar,
            }],
            leaf_type: novarocks_mv::persistence::test_support::fixture_type(source_type),
            whole_subtree: false,
            read_declaration: None,
        }];
        let source_fields = vec![
            novarocks_mv::persistence::aggregate_bindings::MvCreateRelationObservation {
                occurrence_id: 0,
                provider_object_id: Bytes::copy_from_slice(persisted_object.as_bytes()),
                fields: vec![
                    novarocks_mv::persistence::aggregate_bindings::MvCreateSourceFieldObservation {
                        field_ordinal: 0,
                        field_name: "id".into(),
                        provider_field_id: Bytes::from_static(b"id-1"),
                        source_type: novarocks_mv::persistence::test_support::fixture_type(
                            source_type,
                        ),
                        nullable: true,
                    },
                ],
            },
        ];
        let binding = BindingDocument {
            occurrences: vec![occurrence],
            outputs: novarocks_mv::persistence::create_documents::build_binding_outputs(
                &persistence,
                &source_fields,
            )
            .unwrap(),
            dependencies: Vec::new(),
            aggregate_state: None,
            view: None,
        };
        // Pure captured facts use the same CREATE authors as the active reader.
        // These values grant neither Provider permission nor a management admission.
        let plan = finish_mv_create_preparation(
            shape,
            statement,
            property,
            persistence,
            source_fields,
            binding,
            BTreeMap::from([(
                format!("{current_catalog}.{current_database}.orders"),
                observation,
            )]),
        )
        .unwrap();
        let seed = Arc::new(
            plan.projection_seed(statement, Some(current_catalog), current_database)
                .unwrap(),
        );
        (plan, seed)
    }

    #[test]
    fn typed_storage_declarations_use_the_original_mv_analysis_and_keep_the_input() {
        use crate::mv::domain::application::{MvCreateStatement, MvCreateStorage};
        use crate::mv::domain::refresh::target::IcebergMvTarget;
        use crate::query_execution::mv_assembly::create_publication::CreateStorageDeclarations;
        use novarocks_connector_types::ConnectorDataType;
        use novarocks_connector_types::DdlPropertyValue;

        let stop = ConnectorStopOwner::new();
        let context = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(5),
            stop.view(),
            4096,
            64 * 1024,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        let sql = "SELECT id, count(*) AS n FROM iceberg.db.orders GROUP BY id";
        let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
        let properties: Arc<[(Arc<str>, DdlPropertyValue)]> = vec![
            ("format_version".into(), DdlPropertyValue::Integer(3)),
            (
                "partitioning".into(),
                DdlPropertyValue::ArrayVarchar(vec![Some("bucket(id, 4)".into())]),
            ),
        ]
        .into();
        let statement = MvCreateStatement {
            if_not_exists: false,
            replace: false,
            comment: None,
            policy: Default::default(),
            refresh: Default::default(),
            select_sql: sql.into(),
            select_query: query,
            storage: MvCreateStorage {
                target: IcebergMvTarget {
                    catalog: "iceberg".into(),
                    namespace: "db".into(),
                    table: "new_mv".into(),
                },
                binding: ConnectorProviderBindingKey {
                    instance_id: ConnectorInstanceId::parse("iceberg").unwrap(),
                    incarnation: novarocks_connector_types::testkit::provider_binding_epoch(),
                },
                properties: Arc::clone(&properties),
            },
        };
        let (plan, _) = plan_from_statement(&context, &statement, "iceberg", "db");
        let expected_outputs = plan
            .stateless_output_declarations()
            .iter()
            .map(|output| output.value_type().clone())
            .collect::<Vec<_>>();
        let state = plan.aggregate_state_layout.as_ref().unwrap();
        assert!(
            state
                .state_columns
                .iter()
                .any(|column| column.ddl.name == "_mv_key_0")
        );
        let CreatePublicationOutput::StageDeclarations {
            columns,
            storage:
                CreateStorageDeclarations {
                    visible_partition_sources,
                    properties: staged_properties,
                    stateless_output_declarations,
                },
            application_properties,
        } = (CreatePublicationInput::StageDeclarations { plan })
            .run()
            .unwrap()
        else {
            panic!("typed stage declarations");
        };
        assert!(Arc::ptr_eq(&properties, &staged_properties));
        assert_eq!(stateless_output_declarations, Some(expected_outputs));
        let visible = visible_partition_sources
            .iter()
            .map(AsRef::as_ref)
            .collect::<Vec<_>>();
        assert_eq!(visible, ["id", "n"]);
        assert_eq!(
            columns
                .iter()
                .map(|column| (column.name.as_ref(), &column.data_type, column.nullable))
                .collect::<Vec<_>>(),
            [
                ("id", &ConnectorDataType::BigInt, true),
                ("n", &ConnectorDataType::BigInt, false),
            ]
        );
        assert!(!application_properties.contains_key("format-version"));
    }

    fn fixture_document_target(
        plan: &IcebergMvCreatePlan,
    ) -> ConnectorPreparedCreateDocumentTarget {
        let instance_id = ConnectorInstanceId::parse("iceberg").unwrap();
        ConnectorPreparedCreateDocumentTarget::try_new(
            ConnectorProviderBindingKey {
                instance_id: instance_id.clone(),
                incarnation: ProviderBindingEpoch::from_bytes([1; 16]),
            },
            CatalogHandle::new(instance_id.clone(), CatalogVersion::from_bytes([2; 32])),
            novarocks_connector_types::testkit::connector_mutation_operation_id(),
            ConnectorTableIdentity {
                instance_id,
                namespace: plan.target.namespace.clone().into(),
                table: plan.target.table.clone().into(),
            },
            ConnectorTableObjectId::try_new(Bytes::from_static(b"created-object")).unwrap(),
            Bytes::from_static(b"created-schema"),
            Bytes::from_static(b"created-partitions"),
            Bytes::from_static(b"created-sort-order"),
            plan.columns
                .iter()
                .enumerate()
                .map(|(ordinal, column)| {
                    let signature = match column.data_type {
                        novarocks_catalog_types::schema::SqlType::String => "string",
                        novarocks_catalog_types::schema::SqlType::BigInt => "long",
                        novarocks_catalog_types::schema::SqlType::Binary => "binary",
                        ref other => panic!("unexpected CREATE fixture type: {other:?}"),
                    };
                    ConnectorPreparedCreateFieldBinding::try_new(
                        ordinal.try_into().unwrap(),
                        Bytes::from(format!("created-field-{ordinal}")),
                        column.name.clone(),
                        novarocks_mv::persistence::test_support::fixture_type(signature),
                        column.nullable,
                    )
                })
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            Vec::new(),
            Bytes::from_static(b"prepared-document-facts"),
        )
        .unwrap()
    }

    fn create_projection(
        plan: &IcebergMvCreatePlan,
        target: &ConnectorPreparedCreateDocumentTarget,
        documents: &novarocks_mv::persistence::create_documents::MvCreateDocuments,
        definition: &novarocks_mv::persistence::codec::DefinitionDocument,
    ) -> novarocks_mv::persistence::keyed_documents::MvKeyedDocumentProjection {
        use novarocks_mv::product::MvTarget;
        let mut fixture = novarocks_mv::persistence::test_support::KeyedProjectionFixture::new(
            MvTarget::from_parts(
                Some(&plan.target.catalog),
                &plan.target.namespace,
                &plan.target.table,
            ),
            None,
        );
        fixture.object_id = target.object_id().clone();
        fixture.definition = definition.clone();
        fixture.interpretation = documents.interpretation.clone();
        fixture.configuration = documents.configuration.clone();
        fixture.binding = plan.binding_document.clone();
        fixture.mapping = novarocks_mv::persistence::test_support::fixture_mapping(
            &fixture.binding,
            &fixture.interpretation,
        );
        fixture.build().unwrap()
    }

    #[test]
    fn ordinary_view_layout_preserves_create_document_links_and_bytes() {
        use crate::mv::domain::application::{MvCreateStatement, MvCreateStorage};
        use arrow::datatypes::DataType;
        use novarocks_mv::persistence::codec::{
            encode_definition, encode_interpretation, keyed::encode_binding,
        };
        let instance_id = ConnectorInstanceId::parse("iceberg").unwrap();
        let sql = "SELECT id, count(*) AS n FROM iceberg.db.orders GROUP BY id";
        let statement = MvCreateStatement {
            if_not_exists: false,
            replace: false,
            comment: None,
            policy: Default::default(),
            refresh: Default::default(),
            select_sql: sql.into(),
            select_query: novarocks_sql_parser::parser::parse_query(sql).unwrap(),
            storage: MvCreateStorage {
                target: crate::mv::domain::refresh::target::IcebergMvTarget {
                    catalog: "iceberg".into(),
                    namespace: "db".into(),
                    table: "new_mv".into(),
                },
                binding: ConnectorProviderBindingKey {
                    instance_id,
                    incarnation: ProviderBindingEpoch::from_bytes([1; 16]),
                },
                properties: Arc::from([]),
            },
        };
        let stop = ConnectorStopOwner::new();
        let context = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(5),
            stop.view(),
            4096,
            64 * 1024,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        let (mut offsets, offset_seed) = plan_from_statement_with_id_carrier(
            &context,
            &statement,
            "iceberg",
            "db",
            DataType::Utf8,
        );
        let (mut views, view_seed) = plan_from_statement_with_id_carrier(
            &context,
            &statement,
            "iceberg",
            "db",
            DataType::Utf8View,
        );
        let offsets = Arc::get_mut(&mut offsets).expect("test owns its prepared plan");
        let views = Arc::get_mut(&mut views).expect("test owns its prepared plan");
        offsets.created_at_ms = 938;
        views.created_at_ms = 938;

        assert_eq!(
            offsets.create_persistence_facts.outputs()[0].data_type(),
            &DataType::Utf8
        );
        assert_eq!(
            views.create_persistence_facts.outputs()[0].data_type(),
            &DataType::Utf8View
        );
        assert_eq!(offsets.property, views.property);
        let target = fixture_document_target(offsets);
        let build = crate::mv::domain::iceberg_refresh::build_create_documents_for_prepared_target;
        let old = build(offsets, &offset_seed, &target).unwrap();
        let new = build(views, &view_seed, &target).unwrap();
        assert_eq!(
            encode_definition(&old.definition).unwrap().as_bytes(),
            encode_definition(&new.definition).unwrap().as_bytes()
        );
        assert_eq!(
            encode_interpretation(&old.interpretation)
                .unwrap()
                .as_bytes(),
            encode_interpretation(&new.interpretation)
                .unwrap()
                .as_bytes()
        );
        assert_eq!(
            encode_binding(create_projection(offsets, &target, &old, &old.definition).binding())
                .unwrap()
                .as_bytes(),
            encode_binding(create_projection(views, &target, &new, &new.definition).binding())
                .unwrap()
                .as_bytes()
        );
        assert_eq!(
            novarocks_mv::persistence::storage_mapping::storage_mapping_requests(
                &offsets.create_persistence_facts,
                &old.interpretation
            )
            .unwrap()
            .iter()
            .map(|request| request.field_id.clone())
            .collect::<Vec<_>>(),
            novarocks_mv::persistence::storage_mapping::storage_mapping_requests(
                &views.create_persistence_facts,
                &new.interpretation
            )
            .unwrap()
            .iter()
            .map(|request| request.field_id.clone())
            .collect::<Vec<_>>(),
        );
    }

    #[test]
    fn create_definition_retains_source_and_session_resolution_through_persistence() {
        use novarocks_mv::persistence::codec::{
            ConfigurationDocument, QueryDialect, decode_configuration, decode_definition,
            encode_configuration, encode_definition,
        };
        use novarocks_sql_parser::ast::SyntaxEq;
        let expected_source = "select id /* 保留原文：多字节注释 */ ,\n\tcount() AS n -- 保留排版\n  from orders\n group by id";
        let sql = format!(
            "CREATE MATERIALIZED VIEW published.saved AS /* outside */ {expected_source} /* outside */"
        );
        let novarocks_sql_parser::ast::TrinoStatement::CreateMaterializedView(create) =
            novarocks_sql_parser::parser::parse_statement(&sql).unwrap()
        else {
            panic!("CREATE fixture");
        };
        let (_, target) =
            crate::mv::command::resolve_trino_target(&create.name, Some("iceberg"), "session_db")
                .unwrap();
        let select_sql = crate::mv::command::create_query_source(&sql, &create).unwrap();
        assert_eq!(select_sql.as_bytes(), expected_source.as_bytes());
        let statement = crate::mv::domain::application::MvCreateStatement {
            if_not_exists: create.not_exists,
            replace: create.replace,
            comment: create.comment,
            policy: Default::default(),
            refresh: Default::default(),
            select_sql: select_sql.into(),
            select_query: create.query,
            storage: crate::mv::domain::application::MvCreateStorage {
                target,
                binding: ConnectorProviderBindingKey {
                    instance_id: ConnectorInstanceId::parse("iceberg").unwrap(),
                    incarnation: novarocks_connector_types::testkit::provider_binding_epoch(),
                },
                properties: Arc::from([]),
            },
        };
        let stop = ConnectorStopOwner::new();
        let context = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(5),
            stop.view(),
            4096,
            64 * 1024,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        let (plan, seed) = plan_from_statement(&context, &statement, "iceberg", "session_db");
        assert_eq!(
            seed.definition.query_definition.raw_query_source.as_bytes(),
            expected_source.as_bytes()
        );
        assert_eq!(plan.target.namespace, "published");
        assert_eq!(plan.base_refs[0].namespace, "session_db");
        let target = fixture_document_target(&plan);
        // Exercise the exact author called by CreatePublicationInput::run. No
        // stage, publication, repository write, or execution is claimed.
        let documents =
            crate::mv::domain::iceberg_refresh::build_create_documents_for_prepared_target(
                &plan, &seed, &target,
            )
            .unwrap();
        assert_eq!(
            documents.definition.query.effective_sql.as_bytes(),
            expected_source.as_bytes()
        );
        let expected_configuration = ConfigurationDocument::default();
        assert_eq!(documents.configuration, expected_configuration);
        let configuration = encode_configuration(&documents.configuration).unwrap();
        assert_eq!(
            decode_configuration(configuration.as_bytes()).unwrap(),
            expected_configuration,
        );
        let encoded = encode_definition(&documents.definition).unwrap();
        let reloaded = decode_definition(encoded.as_bytes()).unwrap();
        assert_eq!(
            reloaded.query.effective_sql.as_bytes(),
            expected_source.as_bytes()
        );
        assert_eq!(reloaded.query.dialect, QueryDialect::Trino);
        assert_eq!(reloaded.query.resolution.default_catalog, "iceberg");
        assert_eq!(reloaded.query.resolution.default_namespace, "session_db");
        assert_ne!(
            reloaded.query.resolution.default_namespace,
            plan.target.namespace
        );
        let identity = novarocks_catalog_types::naming::TableIdentity::new(
            &plan.target.catalog,
            &plan.target.namespace,
            &plan.target.table,
        );
        let reread = crate::mv::domain::refresh::definition::read_stored_mv_query(
            &reloaded.query.effective_sql,
            &identity,
        )
        .unwrap();
        assert!(reread.syntax_eq(&statement.select_query));
        // Decode the actual CREATE documents as a keyed Current, then call the
        // same stored-source author used by refresh preparation and EXPLAIN.
        // This remains a component test, not Provider publication or a
        // REFRESH execution.
        let projection = novarocks_mv::persistence::keyed_documents::StoredKeyedMvProjection {
            mv_id: 1,
            facts: create_projection(&plan, &target, &documents, &reloaded),
        };
        assert_eq!(
            projection.facts.definition().query.effective_sql.as_bytes(),
            expected_source.as_bytes()
        );
        let refreshed =
            crate::query_execution::mv_assembly::refresh_preparation::canonical_mv_select_query(
                &projection,
            )
            .unwrap();
        let novarocks_sql_parser::ast::SetExpr::Select(select) = refreshed.body.as_ref() else {
            panic!("stored aggregate SELECT");
        };
        let novarocks_sql_parser::ast::SelectItem::SingleColumn(single_column) =
            &select.projection[1]
        else {
            panic!("stored aggregate expression");
        };
        let Some(_) = &single_column.alias else {
            panic!("stored aggregate expression");
        };
        let expr = &single_column.expression;

        let count_offset = expected_source.find("count(").unwrap();
        assert!(expected_source[..count_offset].chars().count() < count_offset);
        assert_eq!(expr.span().start(), count_offset);
        let preparation = novarocks_sql::compiler::SqlCapturedCatalogPreparation::try_new(
            refreshed,
            Some(&reloaded.query.resolution.default_catalog),
            &reloaded.query.resolution.default_namespace,
            novarocks_sql::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
        let [need] = preparation.needs() else {
            panic!("one stored source dependency");
        };
        assert_eq!(need.relation().catalog, "iceberg");
        assert_eq!(need.relation().namespace, "session_db");
        assert_eq!(need.relation().table, "orders");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_non_negative_stage_failure_retains_the_unbound_create_responsibility() {
        for mode in 0..4 {
            let mut cpu = InternalResultCpuOwner::try_new_for_test().unwrap();
            let (control, _, mut driver) = root_control(&mut cpu);
            let root = control
                .try_begin_root(WorkRequest::new(WorkClass::Management))
                .unwrap();
            let scope = root.owner.scope();
            bind(&scope, &mut driver);
            let io = MetadataIoAdmission::for_original_source(&root.owner, Vec::new()).unwrap();
            with_driver(
                &control,
                &mut driver,
                poll_fn(|cx| {
                    if io.poll_progress(&root.owner, cx).unwrap() {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                }),
            )
            .await;
            let capacity = io.root_capacity().unwrap();
            let window = capacity.try_window_alias().unwrap();
            let context = ConnectorRequestContext::try_new(
                Instant::now() + Duration::from_secs(5),
                ConnectorStopOwner::new().view(),
                4096,
                65536,
                novarocks_connector_types::testkit::statement_operation_identity(),
            )
            .unwrap()
            .with_io_admission(io.clone());
            let instance_id = ConnectorInstanceId::parse("iceberg").unwrap();
            let base =
                novarocks_catalog::test_support::test_control_binding_for(instance_id.clone(), 8);
            let descriptor = base.descriptor().clone();
            let incarnation = base.incarnation();
            let (plan, seed) = plan(
                &context,
                ConnectorProviderBindingKey {
                    instance_id: instance_id.clone(),
                    incarnation,
                },
            );
            let entrance = Arc::new(ManagementEntrance::new(
                DeploymentOwner::parse("deployment-test").unwrap(),
                ProcessIncarnation::parse("process-test").unwrap(),
            ));
            let prepares = Arc::new(AtomicUsize::new(0));
            let stage = Arc::new(RefusingStage {
                descriptor: descriptor.clone(),
                incarnation,
                entrance: entrance.clone(),
                mode,
                prepares: prepares.clone(),
            });
            let documents = ConnectorDocumentStorageBinding::try_new(
                descriptor.clone(),
                incarnation,
                None,
                Some(Arc::new(AdmittingManagement {
                    descriptor: descriptor.clone(),
                    incarnation,
                })),
            )
            .unwrap();
            let binding = ConnectorControlBinding::try_new_with_all_capabilities_and_staged_create(
                descriptor,
                incarnation,
                novarocks_connector_types::testkit::connector_control_runtime_id(),
                base.metadata().clone(),
                base.planning().clone(),
                base.execution_distribution().clone(),
                None,
                None,
                None,
                Some(stage),
                None,
                None,
            )
            .unwrap()
            .with_catalog_properties(catalog_properties(&instance_id))
            .unwrap()
            .try_with_document_storage(Some(documents))
            .unwrap();
            let planning = ConnectorControlPlanningPin::new(Arc::new(binding), || {});
            let catalog = planning.binding().catalog_handle().unwrap().clone();
            let table = ConnectorTableIdentity {
                instance_id,
                namespace: Arc::from("db"),
                table: Arc::from("new_mv"),
            };
            let operation_id = uuid::Uuid::now_v7();
            let (_, repository) = crate::mv::domain::test_admission::keyed_product().await;
            let readiness = Arc::new(crate::mv::domain::readiness::MvReadinessPort::from_product(
                novarocks_mv::readiness::MvKeyedReadinessService::new(repository, Arc::default()),
                tokio::runtime::Handle::current(),
                entrance.clone(),
            ));
            let host = Arc::new(novarocks_catalog::ConnectorControlHost::new());
            let ports = {
                let trc_catalog = Arc::new(
                    crate::catalog_application::query_catalog::new_query_catalog_service(),
                );
                let trc_controls = host.clone();
                let trc_system_relations = std::sync::Arc::new(
                    novarocks_query::system_tables::SystemTableRegistry::try_new([])
                        .expect("sealed declaration fixture"),
                );
                IcebergMvCorePorts::new_with_management_entrance(
                    Arc::new(
                        novarocks_builtin_functions::build_builtin_engine_function_catalog()
                            .unwrap(),
                    ),
                    trc_catalog.clone(),
                    None,
                    trc_controls.clone(),
                    host,
                    readiness,
                    Arc::new(UnavailableMvStorageObservationPort),
                    entrance.clone(),
                    crate::application::test_constant_policy(),
                    Arc::new(novarocks_query::view::QueryViewService::new()),
                    trc_system_relations,
                    novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue(
                    ),
                )
            };
            let wake = Arc::new(Wake::default());
            let cancellation = QueryCancellationView::governed(scope.cancellation().unwrap(), None);
            let requests = Arc::new(NoRepositoryIo);
            let gate = Arc::new(MvRefreshPreparationIo::new(
                MvRefreshPreparationServices {
                    cpu: cpu.runtime(),
                    scope: scope.clone(),
                    window: window.clone(),
                    cancellation: cancellation.clone(),
                    runtime: tokio::runtime::Handle::current(),
                    wake: wake.clone(),
                    requests: requests.clone(),
                },
                io.original_result_scope(&context).unwrap(),
            ));
            let turn = MvRefreshTurnCustody::new(
                gate.clone(),
                cpu.runtime(),
                scope.clone(),
                window.clone(),
                cancellation.clone(),
                tokio::runtime::Handle::current(),
                wake.clone(),
            );
            let source = CreateOriginal::new(CreateOriginalInput {
                public: None,
                public_name: None,
                replacement: None,
                plan,
                seed,
                ports,
                planning,
                session_properties: Arc::default(),
                operation_id,
                context,
                name_metadata_cpu: Arc::new(CurrentProjectionMetadataCpu::business(
                    cpu.runtime(),
                    scope.clone(),
                    window.clone(),
                    cancellation.clone(),
                    tokio::runtime::Handle::current(),
                    wake.clone(),
                )),
                cancellation,
                io: io.clone(),
                cpu: turn,
            })
            .unwrap();
            source.prepare().await;
            let mut prepared = None;
            source.take_phase_result_in(&mut prepared).unwrap();
            assert!(prepared.unwrap().is_ok());
            let mut phase = source.stage();
            with_driver(
                &control,
                &mut driver,
                poll_fn(|cx| {
                    wake.0.register(cx.waker());
                    Pin::new(&mut phase).poll(cx)
                }),
            )
            .await;
            drop(phase);
            let mut result = None;
            source.take_phase_result_in(&mut result).unwrap();
            assert!(result.unwrap().is_err());
            assert_eq!(prepares.load(Ordering::SeqCst), 1);
            let replacement = CreateIntent::try_new(
                catalog,
                table.clone(),
                EffectIdentity::from_bytes(*uuid::Uuid::now_v7().as_bytes()),
            )
            .unwrap();
            let next = || {
                entrance.acquire_async(
                    ManagementRequest::for_create_intent(
                        replacement.clone(),
                        EffectScope::CATALOG_COMMIT,
                    ),
                    std::future::pending(),
                )
            };
            if mode < 2 {
                assert_eq!(
                    entrance.management_phase(&table),
                    MvManagementPhase::AwaitingCreateBinding
                );
            } else {
                assert_eq!(
                    entrance.management_phase(&table),
                    MvManagementPhase::NotObserved
                );
            }
            // Actual CPU/MIO exit is observable independently of the retained
            // unbound responsibility. Unknown is not a full-close proof.
            with_driver(
                &control,
                &mut driver,
                poll_fn(|cx| {
                    wake.0.register(cx.waker());
                    let _ = source.poll_closed(cx);
                    if source.physical_exit_observed() {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                }),
            )
            .await;
            assert!(source.local_health_failure().is_none());
            drop(source);
            // Disposal releases the original activity lease after physical exit.
            // Keep the unbound CREATE fact without occupying the public name.
            if mode < 2 {
                assert_eq!(
                    entrance.management_phase(&table),
                    MvManagementPhase::AwaitingCreateBinding
                );
            } else {
                assert_eq!(
                    entrance.management_phase(&table),
                    MvManagementPhase::NotObserved
                );
            }
            assert!(entrance.check_name_isolation(&table).is_ok());
            assert!(next().await.is_ok());
            drop(gate);
            drop(window);
            drop(capacity);
            drop(io);
            drop(scope);
            root.owner.complete();
            root.business.release();
            drop(driver);
            drop(control);
            cpu.shutdown_until(Instant::now() + Duration::from_secs(5))
                .await
                .unwrap();
        }
    }
}
