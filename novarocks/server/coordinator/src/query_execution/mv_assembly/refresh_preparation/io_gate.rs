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

//! The pure MV reader's single named I/O suspension slot.
//!
//! A reader turn never polls an external future. The original async driver
//! services this slot only after that turn's physical worker and forwarder
//! have both exited. Cancellation of a driver borrower does not own this slot.

use novarocks_connector_api::connector::ConnectorOperationControl;
use std::future::Future;
use std::pin::Pin;
use std::sync::{
    Arc, Mutex, OnceLock,
    atomic::{AtomicBool, Ordering},
};
use std::task::{Context, Poll};

use crate::mv::domain::application::{MvApplicationError, MvApplicationErrorKind};
use novarocks_connector_api::connector::{ConnectorControlPlanningPin, ConnectorMvPartitionRemoval, ConnectorOriginalResultScope, ConnectorRequestContext, ConnectorTableMetadata, ConnectorTablePreparation, ConnectorTableRequest, ConnectorTableResolution, ProviderMetadataCpuPort, StatisticsEvidence, StatisticsMetricRequest, StatisticsReadRequest};
use novarocks_connector_types::{ConnectorError, ConnectorTableIdentity};

use super::captured_sources::CapturedRefreshSources;
/// Concrete inputs only. There is no callback or caller-supplied future.
use crate::mv::domain::iceberg_refresh::IcebergMvCorePorts;
use crate::mv::domain::refresh::pending_fence::PendingFence;
use crate::mv::domain::staged_create::{
    AdmittedMvPublication, CurrentProjectionCapture, MvPublicationAdmissionReceiving,
};
use novarocks_mv::management::{
    ManagementAdmissionError, ManagementDependencySet, ManagementEntrance, PublicMvMutationKey,
    PublicMvMutationObligation,
};
use novarocks_mv::persistence::keyed_documents::{
    MvKeyedDocumentProjection, MvKeyedObservedCurrentDocuments, StoredKeyedMvProjection,
};
use novarocks_connector_api::connector::document_storage::{
    ConnectorDocumentStorage, KeyedDocumentObservationRequest,
};
use novarocks_connector_api::connector::read_stack::{
    ConnectorMvTargetPartitionSelection, ConnectorPreparedSourceRead,
    ConnectorReadSourcePreparationRequest,
};

#[expect(
    clippy::large_enum_variant,
    reason = "The complete request stays in the original Arc-owned gate slot and its single loan, then moves into the existing boxed operation; inline variants avoid another request allocation."
)]
enum Request {
    AcquirePublicMvMutation {
        entrance: Arc<ManagementEntrance>,
        key: PublicMvMutationKey,
    },
    InstallNamedCurrent {
        source: IcebergMvCorePorts,
        observed: Box<crate::mv::domain::lake_rebuild::NamedCurrent>,
        mutation_planning: Option<ConnectorControlPlanningPin>,
        context: ConnectorRequestContext,
    },
    ObserveCurrent {
        documents: ConnectorDocumentStorage,
        request: KeyedDocumentObservationRequest,
        public: Arc<novarocks_connector_api::connector::ConnectorCurrentView>,
    },
    ObserveFull {
        documents: ConnectorDocumentStorage,
        request: KeyedDocumentObservationRequest,
    },
    PreparePartitionRemoval {
        documents: ConnectorDocumentStorage,
        table: ConnectorTableMetadata,
        selection: ConnectorMvTargetPartitionSelection,
        context: ConnectorRequestContext,
    },
    ObserveAggregateState {
        documents: ConnectorDocumentStorage,
        request: KeyedDocumentObservationRequest,
        storage: novarocks_connector_types::ConnectorTableObjectId,
        published: Option<i64>,
    },
    #[cfg(novarocks_dev_controls)]
    AggregateStateObservedBarrier,
    WriteBindingMarker {
        source: IcebergMvCorePorts,
        planning: ConnectorControlPlanningPin,
        public: Arc<novarocks_connector_api::connector::ConnectorCurrentView>,
        observed: MvKeyedObservedCurrentDocuments,
        expected: Arc<MvKeyedDocumentProjection>,
        marker: novarocks_mv::persistence::codec::Marker,
        context: ConnectorRequestContext,
    },
    ResetStorage {
        source: IcebergMvCorePorts,
        planning: ConnectorControlPlanningPin,
        observed: Box<MvKeyedObservedCurrentDocuments>,
        operation_id: novarocks_connector_types::ConnectorMutationOperationId,
        operation: novarocks_connector_api::connector::ConnectorCatalogMutationOperation,
        cleanup: Box<super::reset_io::ResetAggregateCleanup>,
        context: ConnectorRequestContext,
    },
    CreateResetState {
        source: IcebergMvCorePorts,
        planning: ConnectorControlPlanningPin,
        table: novarocks_connector_types::ConnectorTableIdentity,
        object: novarocks_connector_types::ConnectorTableObjectId,
        layout: Box<novarocks_sql::planning::mv_aggregate_layout::SqlMvAggregateStateTableLayout>,
        origin: novarocks_connector_types::LakePublicationId,
        properties: Arc<novarocks_query::sql::session::registry::SessionPropertyInputs>,
        context: ConnectorRequestContext,
    },
    Admit {
        source: IcebergMvCorePorts,
        planning_pin: ConnectorControlPlanningPin,
        projection: StoredKeyedMvProjection,
        management_dependencies: ManagementDependencySet,
        id: novarocks_connector_types::LakePublicationId,
        context: ConnectorRequestContext,
    },
    ContentStatistics {
        planning_pin: ConnectorControlPlanningPin,
        request: StatisticsReadRequest,
    },
    CompleteTableObservation {
        planning_pin: ConnectorControlPlanningPin,
        original: ConnectorTableMetadata,
        context: ConnectorRequestContext,
    },
    ViewMetadata {
        planning_pin: ConnectorControlPlanningPin,
        request: novarocks_connector_api::connector::ConnectorViewRequest,
    },
    ViewCapabilities {
        planning_pin: ConnectorControlPlanningPin,
        context: ConnectorRequestContext,
    },
    ViewReplacePreflight {
        planning_pin: ConnectorControlPlanningPin,
        operation: novarocks_connector_api::connector::ConnectorMaterializedViewMutation,
        context: ConnectorRequestContext,
    },
    CurrentView {
        planning_pin: ConnectorControlPlanningPin,
        request: novarocks_connector_api::connector::ConnectorViewRequest,
    },
    Metadata {
        planning_pin: ConnectorControlPlanningPin,
        request: ConnectorTableRequest,
    },
    SourceMetadata {
        planning_pin: ConnectorControlPlanningPin,
        request: ConnectorTableRequest,
    },
    SourceRead {
        source: IcebergMvCorePorts,
        planning_pin: ConnectorControlPlanningPin,
        request: ConnectorReadSourcePreparationRequest,
        context: ConnectorRequestContext,
    },
}
enum Response {
    AcquirePublicMvMutation(Result<PublicMvMutationObligation, MvApplicationError>),
    InstallNamedCurrent(Box<Result<StoredKeyedMvProjection, MvApplicationError>>),
    ObserveCurrent(Box<Result<MvKeyedObservedCurrentDocuments, MvApplicationError>>),
    PreparePartitionRemoval(Result<ConnectorMvPartitionRemoval, ConnectorError>),
    ObserveFull(
        Box<
            Result<
                novarocks_connector_api::connector::FullKeyedDocumentView,
                novarocks_connector_api::connector::KeyedDocumentReadError,
            >,
        >,
    ),
    ObserveAggregateState(
        Box<
            Result<
                novarocks_connector_api::connector::ConnectorAggregateStateObservation,
                novarocks_connector_api::connector::KeyedDocumentReadError,
            >,
        >,
    ),
    #[cfg(novarocks_dev_controls)]
    AggregateStateObservedBarrier(Result<(), MvApplicationError>),
    WriteBindingMarker(Result<(), MvApplicationError>),
    ResetStorage(Result<(), MvApplicationError>),
    CreateResetState(
        Box<Result<super::super::create_publication::CreatedAggregateState, MvApplicationError>>,
    ),
    Admit(Result<(), MvApplicationError>),
    ContentStatistics(Result<StatisticsEvidence, ConnectorError>),
    MetadataReady,
    ViewMetadataReady,
    ViewCapabilities(Result<novarocks_connector_api::connector::ConnectorViewCapabilities, ConnectorError>),
    ViewReplacePreflight(
        Result<Arc<[novarocks_connector_api::connector::ConnectorViewColumn]>, ConnectorError>,
    ),
    CurrentView(
        Box<Result<Option<novarocks_connector_api::connector::ConnectorCurrentView>, ConnectorError>>,
    ),
    SourceRead(Result<(), ConnectorError>),
}
type Operation = Pin<Box<dyn Future<Output = Response> + Send + 'static>>;
#[expect(
    clippy::large_enum_variant,
    reason = "The original Arc-owned gate has one complete state slot and loan; Running already owns its boxed operation, so inline request and response variants avoid per-phase containers."
)]
enum State {
    Idle,
    Requested(Request),
    Running(Operation),
    Returned(Response),
    Poisoned,
}

pub(crate) struct MvRefreshPreparationServices {
    pub(crate) cpu: crate::query_execution::internal_result_cpu::InternalResultCpu,
    pub(crate) scope: novarocks_workload_control::WorkScope,
    pub(crate) window: novarocks_workload_control::ResultWindowAlias,
    pub(crate) cancellation: novarocks_query::cancellation::QueryCancellationView,
    pub(crate) runtime: tokio::runtime::Handle,
    pub(crate) wake: Arc<dyn crate::wake::StatusIntakeWake>,
    pub(crate) requests: Arc<dyn novarocks_state_store::StateStoreExecutionRequests>,
}
struct SourceReceiving {
    result: Option<Result<ConnectorPreparedSourceRead, ConnectorError>>,
    owner: Option<novarocks_connector_api::connector::ConnectorProcessLocalPayload>,
    cpu: Arc<dyn ProviderMetadataCpuPort>,
}
// The actual Provider future only borrows the opaque-owner slot. Unwind
// restores that same owner before the original driver may retire its future.
struct SourceOwnerLoan {
    gate: std::sync::Weak<MvRefreshPreparationIo>,
    owner: Option<novarocks_connector_api::connector::ConnectorProcessLocalPayload>,
}
impl Drop for SourceOwnerLoan {
    fn drop(&mut self) {
        let gate = self
            .gate
            .upgrade()
            .expect("original scan gate outlives its child");
        let mut receiver = gate.source_result.lock().unwrap_or_else(|e| e.into_inner());
        let receiver = receiver
            .as_mut()
            .expect("original scan receiver was installed");
        assert!(
            receiver.owner.is_none(),
            "original scan owner restored twice"
        );
        receiver.owner = self.owner.take();
    }
}
struct Retained {
    _owner: Option<novarocks_connector_api::connector::ConnectorProcessLocalPayload>,
    cpu: Arc<dyn ProviderMetadataCpuPort>,
}
/// Select the stable business result and transfer its original custody only
/// after the caller has observed the real CPU close. Failed close keeps both slots intact.
fn receive_prepared_source_result(
    receiving: &Mutex<Option<SourceReceiving>>,
    retired_originals: &Mutex<Option<Vec<Retained>>>,
    closed: Result<(), ConnectorError>,
) -> Result<ConnectorPreparedSourceRead, MvApplicationError> {
    // An unproven close leaves original Source/CPU in the receiving slot.
    if let Err(close_error) = closed {
        // The raw business failure was selected before the child/CPU close.
        // Keep the entire receiving slot for the original health/exit owner.
        let received = receiving.lock().unwrap_or_else(|e| e.into_inner());
        let original = received
            .as_ref()
            .and_then(|value| value.result.as_ref())
            .and_then(|result| result.as_ref().err());
        return Err(provider_error(original.cloned().unwrap_or(close_error)));
    }
    let mut received = receiving
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take()
        .expect("original source result preceded its child exit");
    let result = received
        .result
        .take()
        .expect("original source raw result is present");
    retired_originals
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_mut()
        .expect("original MV retained custody is not loaned")
        .push(Retained {
            _owner: received.owner,
            cpu: received.cpu,
        });
    result.map_err(provider_error)
}

#[cfg(novarocks_dev_controls)]
#[derive(Clone)]
struct SourceWindowControl {
    controls: Arc<crate::mv::test_controls::MvTestControls>,
    target: novarocks_sql::planning::mv::SqlMvTarget,
}

pub(crate) struct MvRefreshPreparationIo {
    public_mutation: Option<Mutex<Vec<(PublicMvMutationKey, PublicMvMutationObligation)>>>,
    pending_fence: OnceLock<(
        Arc<PendingFence>,
        ConnectorControlPlanningPin,
        Arc<MvKeyedDocumentProjection>,
    )>,
    state: Mutex<Option<State>>,
    poisoned: AtomicBool,
    retired_originals: Mutex<Option<Vec<Retained>>>,
    services: Arc<MvRefreshPreparationServices>,
    original: ConnectorOriginalResultScope,
    admission: Arc<MvPublicationAdmissionReceiving>,
    registration: Arc<CurrentProjectionCapture>,
    marker_registration: OnceLock<Arc<CurrentProjectionCapture>>,
    reset_effects: Arc<super::reset_io::ResetEffects>,
    reset_state_receiving: Arc<crate::mv::domain::staged_create::create_original::private_aggregate_create::PrivateAggregateCreateReceiving>,
    reset_state: Arc<tokio::sync::Mutex<Option<(
        crate::mv::domain::staged_create::create_original::private_aggregate_create::PrivateAggregateCreate,
        novarocks_connector_api::connector::ConnectorStagedCreateSession,
    )>>>,
    metadata_result: Mutex<Option<Result<ConnectorTablePreparation, ConnectorError>>>,
    view_result:
        Mutex<Option<Result<novarocks_connector_api::connector::ConnectorViewPreparation, ConnectorError>>>,
    source_result: Mutex<Option<SourceReceiving>>,
    current_metadata_cpu: Arc<crate::mv::domain::staged_create::CurrentProjectionMetadataCpu>,
    sources: Arc<CapturedRefreshSources>,
    #[cfg(novarocks_dev_controls)]
    source_window_control: Option<SourceWindowControl>,
}

struct Loan<'a> {
    owner: &'a MvRefreshPreparationIo,
    state: Option<State>,
}
impl Drop for Loan<'_> {
    fn drop(&mut self) {
        // Keep a panicking foreign future in its original slot. Re-polling it
        // is forbidden; the outer Source retains the original health cause.
        let state = self.state.take().expect("MV I/O loan owns its state");
        let mut slot = self.owner.state.lock().unwrap_or_else(|e| e.into_inner());
        assert!(slot.is_none(), "MV I/O loan was restored twice");
        *slot = Some(state);
    }
}
impl MvRefreshPreparationIo {
    pub(crate) fn new(
        services: MvRefreshPreparationServices,
        original: ConnectorOriginalResultScope,
    ) -> Self {
        let current_metadata_cpu = Arc::new(
            crate::mv::domain::staged_create::CurrentProjectionMetadataCpu::business(
                services.cpu.clone(),
                services.scope.clone(),
                services.window.clone(),
                services.cancellation.clone(),
                services.runtime.clone(),
                Arc::clone(&services.wake),
            ),
        );
        Self {
            public_mutation: None,
            pending_fence: OnceLock::new(),
            state: Mutex::new(Some(State::Idle)),
            poisoned: AtomicBool::new(false),
            retired_originals: Mutex::new(Some(Vec::new())),
            services: Arc::new(services),
            original,
            admission: Arc::new(MvPublicationAdmissionReceiving::new()),
            registration: Arc::new(CurrentProjectionCapture::new()),
            marker_registration: OnceLock::new(),
            reset_effects: Default::default(),
            reset_state_receiving: Default::default(),
            reset_state: Default::default(),
            metadata_result: Mutex::new(None),
            view_result: Mutex::new(None),
            source_result: Mutex::new(None),
            current_metadata_cpu,
            sources: Arc::new(CapturedRefreshSources::default()),
            #[cfg(novarocks_dev_controls)]
            source_window_control: None,
        }
    }

    pub(crate) fn with_public_mv_mutation(mut self) -> Self {
        self.public_mutation = Some(Mutex::new(Vec::new()));
        self
    }

    pub(super) async fn acquire_public_mv_mutation(
        &self,
        source: &IcebergMvCorePorts,
        key: PublicMvMutationKey,
    ) -> Result<(), MvApplicationError> {
        let Some(retained) = &self.public_mutation else {
            return Ok(());
        };
        if retained
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .any(|(held, _)| held == &key)
        {
            return Ok(());
        }
        let obligation = self.acquire_public_mv_key(source, key.clone()).await?;
        retained
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push((key, obligation));
        Ok(())
    }

    pub(crate) async fn acquire_public_mv_key(
        &self,
        source: &IcebergMvCorePorts,
        key: PublicMvMutationKey,
    ) -> Result<PublicMvMutationObligation, MvApplicationError> {
        let entrance = source
            .management_entrance()
            .map_err(contract_error)?
            .clone();
        let Response::AcquirePublicMvMutation(result) = self
            .exchange(Request::AcquirePublicMvMutation { entrance, key })
            .await
        else {
            panic!("MV gate returned another response to public mutation admission");
        };
        result
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn with_source_window_control(
        mut self,
        controls: Option<Arc<crate::mv::test_controls::MvTestControls>>,
        target: novarocks_sql::planning::mv::SqlMvTarget,
    ) -> Result<Self, novarocks_query::session_error::QueryServiceError> {
        if let Some(controls) = controls {
            if target.catalog.is_none() {
                return Err(novarocks_query::session_error::QueryServiceError::new(
                    novarocks_query::session_error::QueryServiceErrorKind::Internal,
                    "MV source-window control requires its resolved target catalog",
                ));
            }
            self.source_window_control = Some(SourceWindowControl { controls, target });
        }
        Ok(self)
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) async fn aggregate_state_observed(&self) -> Result<(), MvApplicationError> {
        if self.source_window_control.is_none() {
            return Ok(());
        }
        let Response::AggregateStateObservedBarrier(result) =
            self.exchange(Request::AggregateStateObservedBarrier).await
        else {
            panic!("MV aggregate state observation barrier response changed kind");
        };
        result
    }

    pub(crate) fn retain_pending_fence(
        &self,
        fence: Arc<PendingFence>,
        planning: ConnectorControlPlanningPin,
        projection: Arc<MvKeyedDocumentProjection>,
    ) -> Result<(), &'static str> {
        self.pending_fence
            .set((fence, planning, projection))
            .map_err(|_| "MV preparation already owns a Pending fence")
    }

    pub(crate) fn pending_fence(
        &self,
    ) -> Option<&(
        Arc<PendingFence>,
        ConnectorControlPlanningPin,
        Arc<MvKeyedDocumentProjection>,
    )> {
        self.pending_fence.get()
    }

    pub(crate) async fn write_binding_marker(
        &self,
        source: &IcebergMvCorePorts,
        planning: &ConnectorControlPlanningPin,
        public: &Arc<novarocks_connector_api::connector::ConnectorCurrentView>,
        observed: MvKeyedObservedCurrentDocuments,
        expected: &MvKeyedDocumentProjection,
        marker: novarocks_mv::persistence::codec::Marker,
        context: ConnectorRequestContext,
    ) -> Result<(), MvApplicationError> {
        let Response::WriteBindingMarker(result) = self
            .exchange(Request::WriteBindingMarker {
                source: source.clone(),
                planning: planning.clone(),
                public: public.clone(),
                observed,
                expected: Arc::new(expected.clone()),
                marker,
                context,
            })
            .await
        else {
            panic!("original MV gate returned another response to binding marker write");
        };
        result
    }

    pub(crate) async fn reset_storage(
        &self,
        source: &IcebergMvCorePorts,
        planning: &ConnectorControlPlanningPin,
        observed: &MvKeyedObservedCurrentDocuments,
        operation_id: novarocks_connector_types::ConnectorMutationOperationId,
        operation: novarocks_connector_api::connector::ConnectorCatalogMutationOperation,
        cleanup: super::reset_io::ResetAggregateCleanup,
        context: ConnectorRequestContext,
    ) -> Result<(), MvApplicationError> {
        let Response::ResetStorage(result) = self
            .exchange(Request::ResetStorage {
                source: source.clone(),
                planning: planning.clone(),
                observed: Box::new(observed.clone()),
                operation_id,
                operation,
                cleanup: Box::new(cleanup),
                context,
            })
            .await
        else {
            panic!("MV storage reset changed response kind");
        };
        result
    }

    pub(crate) async fn create_reset_state(
        &self,
        source: &IcebergMvCorePorts,
        planning: &ConnectorControlPlanningPin,
        view: &novarocks_connector_api::connector::KeyedDocumentView,
        layout: &novarocks_sql::planning::mv_aggregate_layout::SqlMvAggregateStateTableLayout,
        operation: novarocks_connector_types::ConnectorMutationOperationId,
        properties: Arc<novarocks_query::sql::session::registry::SessionPropertyInputs>,
        context: ConnectorRequestContext,
    ) -> Result<super::super::create_publication::CreatedAggregateState, MvApplicationError> {
        let origin =
            novarocks_connector_types::LakePublicationId::try_from_bytes(operation.to_bytes())
                .map_err(provider_error)?;
        let Response::CreateResetState(result) = self
            .exchange(Request::CreateResetState {
                source: source.clone(),
                planning: planning.clone(),
                table: view.table.clone(),
                object: view.object_id.clone(),
                layout: Box::new(layout.clone()),
                origin,
                properties,
                context,
            })
            .await
        else {
            panic!("MV reset state creation changed response kind");
        };
        *result
    }

    fn loan(&self) -> Loan<'_> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .expect("MV I/O has one original driver");
        Loan {
            owner: self,
            state: Some(state),
        }
    }

    async fn exchange(&self, request: Request) -> Response {
        let mut request = Some(request);
        std::future::poll_fn(|_| {
            let mut loan = self.loan();
            if request.is_some() {
                assert!(
                    matches!(loan.state.as_ref(), Some(State::Idle)),
                    "MV pure reader issued overlapping I/O requests"
                );
                loan.state = Some(State::Requested(request.take().unwrap()));
                return Poll::Pending;
            }
            if matches!(loan.state.as_ref(), Some(State::Returned(_))) {
                let Some(State::Returned(response)) = loan.state.replace(State::Idle) else {
                    unreachable!()
                };
                return Poll::Ready(response);
            }
            assert!(
                !matches!(loan.state.as_ref(), Some(State::Idle | State::Poisoned)),
                "MV pure reader lost its I/O response"
            );
            Poll::Pending
        })
        .await
    }

    /// Called only by the async driver, after the preceding CPU job joined.
    pub(crate) fn poll_io(self: &Arc<Self>, cx: &mut Context<'_>) -> Poll<()> {
        assert!(
            !self.poisoned.load(Ordering::Acquire),
            "MV I/O source is poisoned"
        );
        let mut loan = self.loan();
        if matches!(loan.state.as_ref(), Some(State::Requested(_))) {
            let Some(State::Requested(request)) = loan.state.replace(State::Poisoned) else {
                unreachable!()
            };
            let services = Arc::clone(&self.services);
            #[cfg(novarocks_dev_controls)]
            let source_window_control = self.source_window_control.clone();
            let original = self.original.clone();
            let admission = Arc::clone(&self.admission);
            let original_gate = Arc::downgrade(self);
            let current_metadata_cpu = Arc::clone(&self.current_metadata_cpu);
            let operation: Operation = Box::pin(async move {
                match request {
                    Request::AcquirePublicMvMutation { entrance, key } => {
                        let mut cancellation = std::pin::pin!(services.cancellation.cancelled());
                        let wait = std::future::poll_fn(|cx| {
                            let _runtime = services.runtime.enter();
                            cancellation.as_mut().poll(cx).map(drop)
                        });
                        let result = entrance.acquire_public_mv_mutation([key], wait).await
                            .map_err(|error| match error {
                                ManagementAdmissionError::Cancelled => MvApplicationError::new(
                                    MvApplicationErrorKind::ShutdownCancelled,
                                    "MV statement was cancelled while waiting for the public name or view",
                                ),
                                error => contract_error(error.to_string()),
                            });
                        Response::AcquirePublicMvMutation(result)
                    }
                    Request::ContentStatistics {
                        planning_pin,
                        request,
                    } => {
                        let result = if let Some(statistics) = planning_pin.binding().statistics() {
                            let version = request.data_version.clone();
                            let result = statistics.read_statistics_async(request).await;
                            result.and_then(|evidence| {
                                if evidence.data_version() != &version {
                                    return Err(ConnectorError::new(
                                        novarocks_connector_types::ConnectorErrorKind::CorruptData,
                                        "MV content statistics returned a different data version",
                                    ));
                                }
                                Ok(evidence)
                            })
                        } else {
                            Err(ConnectorError::new(
                                novarocks_connector_types::ConnectorErrorKind::Unsupported,
                                "Original MV table pin has no statistics reader",
                            ))
                        };
                        Response::ContentStatistics(result)
                    }
                    Request::InstallNamedCurrent {
                        source,
                        observed,
                        mutation_planning,
                        context,
                    } => {
                        let result = async {
                            let current = &observed.0;
                            let mutation = if let Some(planning) = mutation_planning {
                                let entrance =
                                    source.management_entrance().map_err(contract_error)?;
                                let documents = planning
                                    .derive_document_storage_lease()
                                    .map_err(provider_error)?;
                                let request = crate::mv::domain::staged_create::keyed_request(
                                    &documents,
                                    current.view.table.clone(),
                                    current.view.object_id.clone(),
                                    context.clone(),
                                );
                                entrance
                                    .reconcile_named_publications(current, &documents, request)
                                    .await
                                    .map_err(provider_error)?;
                                Some((entrance, planning.control_runtime_id()))
                            } else {
                                None
                            };
                            let ready = source
                                .readiness()
                                .in_requests(Arc::clone(&services.requests));
                            let projection = ready
                                .observe_named_current_and_install(
                                    crate::mv::domain::lake_rebuild::NamedCurrent(current.clone()),
                                    context,
                                )
                                .await
                                .map_err(projection_error)?;
                            if let Some((entrance, runtime_id)) = mutation {
                                entrance.bind_named_current(current, runtime_id);
                            }
                            Ok(projection)
                        }
                        .await;
                        Response::InstallNamedCurrent(Box::new(result))
                    }
                    Request::ObserveCurrent {
                        documents,
                        request,
                        public,
                    } => {
                        let result = crate::mv::domain::lake_rebuild::reread_view_storage(
                            &documents, request, &public,
                        )
                        .await
                        .map_err(document_error);
                        Response::ObserveCurrent(Box::new(result))
                    }
                    Request::ObserveFull { documents, request } => Response::ObserveFull(Box::new(
                        documents.observe_full_keyed_documents_async(request).await,
                    )),
                    Request::PreparePartitionRemoval {
                        documents,
                        table,
                        selection,
                        context,
                    } => {
                        let mut prepare = std::pin::pin!(
                            documents.prepare_mv_partition_removal(&table, &selection, context)
                        );
                        let result = std::future::poll_fn(|cx| {
                            let _runtime = services.runtime.enter();
                            prepare.as_mut().poll(cx)
                        })
                        .await;
                        Response::PreparePartitionRemoval(result)
                    }
                    Request::ObserveAggregateState {
                        documents,
                        request,
                        storage,
                        published,
                    } => Response::ObserveAggregateState(Box::new(
                        documents
                            .observe_aggregate_state(request, &storage, published)
                            .await,
                    )),
                    #[cfg(novarocks_dev_controls)]
                    Request::AggregateStateObservedBarrier => {
                        // The original driver polls the test barrier after the
                        // reader turn's worker and forwarder have joined.
                        let control = source_window_control.as_ref().expect(
                            "MV aggregate state observation requires its original test control",
                        );
                        let result = control
                            .controls
                            .recovery_async(
                                control
                                    .target
                                    .catalog
                                    .as_deref()
                                    .expect("resolved MV control target"),
                                &control.target.database,
                                &control.target.name,
                                "aggregate-state-observed",
                            )
                            .await
                            .map_err(|error| {
                                MvApplicationError::new(MvApplicationErrorKind::Engine, error)
                            });
                        Response::AggregateStateObservedBarrier(result)
                    }
                    Request::WriteBindingMarker {
                        source,
                        planning,
                        public,
                        observed,
                        expected,
                        marker,
                        context,
                    } => {
                        let catalog = observed.management_target.catalog().clone();
                        let result = super::binding_marker::write_binding_marker(
                            &source,
                            &planning,
                            observed,
                            marker,
                            context.clone(),
                            async {
                                let _ = services.cancellation.cancelled().await;
                            },
                        )
                        .await;
                        let result = match result {
                            Ok(Some(marker)) => {
                                let completion_error = marker.completion_error.clone();
                                // A metadata-only renewal may already have consumed the
                                // initial Current. Marker settlement owns a new observation.
                                let gate = original_gate
                                    .upgrade()
                                    .expect("original MV gate outlives marker settlement");
                                let marker_registration = Arc::clone(
                                    gate.marker_registration
                                        .get_or_init(|| Arc::new(CurrentProjectionCapture::new())),
                                );
                                drop(gate);
                                let readiness = source
                                    .readiness()
                                    .in_requests(Arc::clone(&services.requests));
                                match source.management_entrance() {
                                    Ok(entrance) => {
                                        crate::mv::domain::staged_create::install_marked_current_projection_async_in(
                                            crate::mv::domain::staged_create::CurrentProjectionServices {
                                                entrance,
                                                readiness: &readiness,
                                                connector_control: source.connector_control(),
                                                metadata_cpu: &current_metadata_cpu,
                                                registration: &marker_registration,
                                            },
                                            catalog,
                                            expected,
                                            marker,
                                            context,
                                            &public,
                                        )
                                        .await
                                        .map_err(|error| {
                                            let error = projection_error(error);
                                            let mut failure = MvApplicationError::new(
                                                MvApplicationErrorKind::KnownCommittedFinalizeFailed,
                                                error.to_string(),
                                            );
                                            if let Some(cause) = error.original_failure() {
                                                failure = failure.with_original_failure(cause.clone());
                                            }
                                            failure
                                        })
                                        .and_then(|()| completion_error.map_or(Ok(()), Err))
                                    }
                                    Err(error) => Err(MvApplicationError::new(
                                        MvApplicationErrorKind::KnownCommittedFinalizeFailed, error,
                                    )),
                                }
                            }
                            Ok(None) => Ok(()),
                            Err(error) => Err(error),
                        };
                        Response::WriteBindingMarker(result)
                    }
                    Request::ResetStorage {
                        source,
                        planning,
                        observed,
                        operation_id,
                        operation,
                        cleanup,
                        context,
                    } => {
                        let gate = original_gate
                            .upgrade()
                            .expect("original MV gate outlives storage reset");
                        let effects = gate.reset_effects.clone();
                        drop(gate);
                        Response::ResetStorage(
                            super::reset_io::reset_storage(
                                &source,
                                &planning,
                                &observed,
                                operation_id,
                                operation,
                                context,
                                &effects,
                                *cleanup,
                                async {
                                    let _ = services.cancellation.cancelled().await;
                                },
                            )
                            .await,
                        )
                    }
                    Request::CreateResetState {
                        source,
                        planning,
                        table,
                        object,
                        layout,
                        origin,
                        properties,
                        context,
                    } => {
                        use crate::mv::domain::staged_create::create_original::private_aggregate_create::{
                            PrivateAggregateCreate, PrivateAggregateCreateInput,
                        };
                        let gate = original_gate
                            .upgrade()
                            .expect("original MV gate outlives private state creation");
                        let original = gate.reset_state.clone();
                        let receiving = gate.reset_state_receiving.clone();
                        drop(gate);
                        let result = async {
                            let staged = planning
                                .derive_staged_create_lease()
                                .map_err(provider_error)?;
                            let documents = planning
                                .derive_document_storage_lease()
                                .map_err(provider_error)?;
                            let mut slot = original.lock().await;
                            if slot.is_some() {
                                return Err(contract_error(
                                    "MV reset already owns its private state creation",
                                ));
                            }
                            let (creator, staged) =
                                slot.insert((PrivateAggregateCreate::new(properties), staged));
                            creator
                                .create(
                                    &PrivateAggregateCreateInput {
                                        host: source.typed_connector_control(),
                                        planning: &planning,
                                        origin,
                                        context: &context,
                                        result_table: &table,
                                        result_object: &object,
                                    },
                                    staged,
                                    &documents,
                                    &layout,
                                    &receiving,
                                )
                                .await
                                .map_err(|error| {
                                    error
                                        .domain
                                        .unwrap_or_else(|| contract_error(error.service.message()))
                                })
                        }
                        .await;
                        Response::CreateResetState(Box::new(result))
                    }
                    Request::Admit {
                        source,
                        planning_pin,
                        projection,
                        management_dependencies,
                        id,
                        context,
                    } => {
                        let result = match source.management_entrance() {
                            Ok(entrance) => {
                                crate::mv::domain::staged_create::admit_mv_publication_async_in(
                                    entrance,
                                    &planning_pin,
                                    &projection,
                                    management_dependencies,
                                    id,
                                    &context,
                                    async {
                                        let _ = services.cancellation.cancelled().await;
                                    },
                                    &admission,
                                )
                                .await
                            }
                            Err(error) => Err(contract_error(error)),
                        };
                        Response::Admit(result)
                    }
                    Request::CompleteTableObservation {
                        planning_pin,
                        original,
                        context,
                    } => {
                        let mut child = planning_pin
                            .binding()
                            .metadata()
                            .complete_table_observation(&original, context);
                        let result = std::future::poll_fn(|cx| child.as_mut().poll(cx)).await;
                        {
                            let gate = original_gate
                                .upgrade()
                                .expect("original MV gate outlives its child");
                            let mut receiver = gate
                                .metadata_result
                                .lock()
                                .unwrap_or_else(|e| e.into_inner());
                            assert!(
                                receiver.is_none(),
                                "original MV observation receiver is occupied"
                            );
                            *receiver = Some(result);
                        }
                        drop(child);
                        Response::MetadataReady
                    }
                    Request::ViewCapabilities {
                        planning_pin,
                        context,
                    } => {
                        let capability = planning_pin
                            .binding()
                            .view_metadata()
                            .expect("view capability admitted before requesting I/O");
                        Response::ViewCapabilities(capability.view_capabilities(context).await)
                    }
                    Request::ViewReplacePreflight {
                        planning_pin,
                        operation,
                        context,
                    } => {
                        let capability = planning_pin
                            .binding()
                            .view_metadata()
                            .expect("view capability admitted before requesting I/O");
                        Response::ViewReplacePreflight(
                            capability
                                .preflight_materialized_view_replace(operation, context)
                                .await,
                        )
                    }
                    Request::CurrentView {
                        planning_pin,
                        request,
                    } => {
                        let capability = planning_pin
                            .binding()
                            .view_metadata()
                            .expect("view capability admitted before requesting I/O");
                        Response::CurrentView(Box::new(capability.current_view(request).await))
                    }
                    Request::ViewMetadata {
                        planning_pin,
                        request,
                    } => {
                        let capability = planning_pin
                            .binding()
                            .view_metadata()
                            .expect("view capability admitted before requesting I/O");
                        let mut child = capability.prepare_view(request);
                        let result = std::future::poll_fn(|cx| child.as_mut().poll(cx)).await;
                        {
                            let gate = original_gate
                                .upgrade()
                                .expect("original MV gate outlives its child");
                            let mut receiver =
                                gate.view_result.lock().unwrap_or_else(|e| e.into_inner());
                            assert!(receiver.is_none(), "original MV view receiver is occupied");
                            *receiver = Some(result);
                        }
                        drop(child);
                        Response::ViewMetadataReady
                    }
                    request @ (Request::Metadata { .. } | Request::SourceMetadata { .. }) => {
                        let (planning_pin, request, source_only) = match request {
                            Request::Metadata {
                                planning_pin,
                                request,
                            } => (planning_pin, request, false),
                            Request::SourceMetadata {
                                planning_pin,
                                request,
                            } => (planning_pin, request, true),
                            _ => unreachable!(),
                        };
                        let mut child = if source_only {
                            planning_pin
                                .binding()
                                .metadata()
                                .prepare_source_table(request)
                        } else {
                            planning_pin.binding().metadata().prepare_table(request)
                        };
                        let result = std::future::poll_fn(|cx| child.as_mut().poll(cx)).await;
                        {
                            let gate = original_gate
                                .upgrade()
                                .expect("original MV gate outlives its child");
                            let mut receiver = gate
                                .metadata_result
                                .lock()
                                .unwrap_or_else(|e| e.into_inner());
                            assert!(
                                receiver.is_none(),
                                "original MV metadata receiver is occupied"
                            );
                            *receiver = Some(result);
                        }
                        // The unique result is in the original gate before the
                        // Provider future is allowed to run its destructor.
                        drop(child);
                        Response::MetadataReady
                    }
                    Request::SourceRead {
                        source,
                        planning_pin,
                        request,
                        context,
                    } => {
                        #[cfg(novarocks_dev_controls)]
                        if let Some(control) = &source_window_control {
                            // The original driver is servicing its named SourceRead
                            // after the reader worker joined, before Provider prepare.
                            if let Err(error) = control
                                .controls
                                .recovery_async(
                                    control
                                        .target
                                        .catalog
                                        .as_deref()
                                        .expect("resolved control target"),
                                    &control.target.database,
                                    &control.target.name,
                                    "source-pinned",
                                )
                                .await
                            {
                                return Response::SourceRead(Err(ConnectorError::new(
                                    novarocks_connector_types::ConnectorErrorKind::Internal,
                                    error,
                                )));
                            }
                        }
                        let cpu = match services.cpu.planning_metadata_cpu_port(
                            &services.scope,
                            services.window.clone(),
                            &planning_pin,
                            services.cancellation.clone(),
                            services.runtime.clone(),
                            Arc::clone(&services.wake),
                        ) {
                            Ok(cpu) => cpu,
                            Err(error) => {
                                return Response::SourceRead(Err(ConnectorError::from_domain(
                                    work_error_kind(&error),
                                    error,
                                )));
                            }
                        };
                        {
                            let gate = original_gate
                                .upgrade()
                                .expect("original scan gate outlives its child");
                            let mut receiver =
                                gate.source_result.lock().unwrap_or_else(|e| e.into_inner());
                            assert!(receiver.is_none(), "original MV scan receiver is occupied");
                            *receiver = Some(SourceReceiving {
                                result: None,
                                owner: None,
                                cpu: Arc::clone(&cpu),
                            });
                        }
                        let mut owner = SourceOwnerLoan {
                            gate: original_gate.clone(),
                            owner: None,
                        };
                        let control = match source
                            .typed_connector_control()
                            .typed_read_for_planning_pin(&planning_pin)
                        {
                            Ok(control) => control,
                            Err(error) => return Response::SourceRead(Err(error)),
                        };
                        let factory = match control.request_factory() {
                            Some(factory) => factory,
                            None => {
                                return Response::SourceRead(Err(ConnectorError::new(
                                    novarocks_connector_types::ConnectorErrorKind::Unsupported,
                                    "MV source preparation requires its exact request factory",
                                )));
                            }
                        };
                        let planning = match novarocks_connector_api::connector::ConnectorPlanningContext::try_from_request(
                            context.without_attempt_capabilities()) {
                            Ok(planning) => planning,
                            Err(error) => return Response::SourceRead(Err(error)),
                        };
                        let read = match factory.for_planning(&planning) {
                            Ok(read) => read,
                            Err(error) => return Response::SourceRead(Err(error)),
                        };
                        let metadata = read.metadata();
                        let session = match crate::query_execution::compiler::typed_connector_session() {
                            Ok(session) => session,
                            Err(error) => return Response::SourceRead(Err(ConnectorError::new(
                                novarocks_connector_types::ConnectorErrorKind::InvalidRequest, error))),
                        };
                        let mut child = metadata.prepare_source_read(
                            &session,
                            &request,
                            &cpu,
                            &original,
                            &mut owner.owner,
                        );
                        let result = std::future::poll_fn(|cx| child.as_mut().poll(cx)).await;
                        {
                            let gate = original_gate
                                .upgrade()
                                .expect("original scan gate outlives its child");
                            let mut receiver =
                                gate.source_result.lock().unwrap_or_else(|e| e.into_inner());
                            let receiver = receiver
                                .as_mut()
                                .expect("original scan receiver was installed");
                            assert!(
                                receiver.result.is_none(),
                                "original scan result received twice"
                            );
                            receiver.result = Some(result);
                        }
                        drop(child);
                        drop(owner);
                        // The receipt contains only frozen facts. Keep the actual
                        // opaque Source and serial CPU here until the original close.
                        let closed = std::future::poll_fn(|cx| cpu.poll_closed(cx)).await;
                        Response::SourceRead(closed)
                    }
                }
            });
            loan.state = Some(State::Running(operation));
        }
        match loan.state.as_mut().expect("MV I/O state") {
            State::Running(operation) => {
                self.poisoned.store(true, Ordering::Release);
                let result = operation.as_mut().poll(cx);
                self.poisoned.store(false, Ordering::Release);
                match result {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(response) => {
                        // Store the result before dropping its child future.
                        // The loan restores it even if that destructor panics.
                        let retired = loan.state.replace(State::Returned(response));
                        self.poisoned.store(true, Ordering::Release);
                        drop(retired);
                        self.poisoned.store(false, Ordering::Release);
                        Poll::Ready(())
                    }
                }
            }
            State::Returned(_) => Poll::Ready(()),
            State::Idle => panic!("MV reader suspended without a named I/O request"),
            State::Requested(_) => unreachable!(),
            State::Poisoned => panic!("MV I/O factory did not complete"),
        }
    }

    pub(crate) async fn install_named_current(
        &self,
        source: &IcebergMvCorePorts,
        observed: MvKeyedObservedCurrentDocuments,
        mutation_planning: Option<&ConnectorControlPlanningPin>,
        context: ConnectorRequestContext,
    ) -> Result<StoredKeyedMvProjection, MvApplicationError> {
        match self
            .exchange(Request::InstallNamedCurrent {
                source: source.clone(),
                observed: Box::new(crate::mv::domain::lake_rebuild::NamedCurrent(observed)),
                mutation_planning: mutation_planning.cloned(),
                context,
            })
            .await
        {
            Response::InstallNamedCurrent(result) => *result,
            _ => panic!("named MV Current installation response changed kind"),
        }
    }

    pub(crate) async fn observe_current(
        &self,
        documents: &ConnectorDocumentStorage,
        request: KeyedDocumentObservationRequest,
        public: &Arc<novarocks_connector_api::connector::ConnectorCurrentView>,
    ) -> Result<MvKeyedObservedCurrentDocuments, MvApplicationError> {
        let Response::ObserveCurrent(result) = self
            .exchange(Request::ObserveCurrent {
                documents: documents.clone(),
                request,
                public: public.clone(),
            })
            .await
        else {
            panic!("MV Current response changed kind")
        };
        *result
    }
    pub(crate) async fn observe_full(
        &self,
        documents: &ConnectorDocumentStorage,
        request: KeyedDocumentObservationRequest,
    ) -> Result<novarocks_connector_api::connector::FullKeyedDocumentView, MvApplicationError> {
        let Response::ObserveFull(result) = self
            .exchange(Request::ObserveFull {
                documents: documents.clone(),
                request,
            })
            .await
        else {
            panic!("MV full observation response changed kind")
        };
        (*result)
            .map_err(novarocks_mv::persistence::documents::MvDocumentError::KeyedStorage)
            .map_err(document_error)
    }
    pub(crate) async fn prepare_partition_removal(
        &self,
        documents: ConnectorDocumentStorage,
        table: &ConnectorTableMetadata,
        selection: &ConnectorMvTargetPartitionSelection,
        context: ConnectorRequestContext,
    ) -> Result<ConnectorMvPartitionRemoval, ConnectorError> {
        let Response::PreparePartitionRemoval(result) = self
            .exchange(Request::PreparePartitionRemoval {
                documents,
                table: table.clone(),
                selection: selection.clone(),
                context,
            })
            .await
        else {
            panic!("MV partition removal response changed kind");
        };
        result
    }

    pub(crate) async fn observe_aggregate_state(
        &self,
        documents: &ConnectorDocumentStorage,
        request: KeyedDocumentObservationRequest,
        storage: novarocks_connector_types::ConnectorTableObjectId,
        published: Option<i64>,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorAggregateStateObservation,
        novarocks_connector_api::connector::KeyedDocumentReadError,
    > {
        let Response::ObserveAggregateState(result) = self
            .exchange(Request::ObserveAggregateState {
                documents: documents.clone(),
                request,
                storage,
                published,
            })
            .await
        else {
            panic!("MV aggregate state observation response changed kind")
        };
        *result
    }
    pub(crate) async fn admit(
        &self,
        source: &IcebergMvCorePorts,
        planning_pin: &ConnectorControlPlanningPin,
        projection: &StoredKeyedMvProjection,
        recovery_management_dependencies: Option<ManagementDependencySet>,
        id: novarocks_connector_types::LakePublicationId,
        context: &ConnectorRequestContext,
    ) -> Result<AdmittedMvPublication, MvApplicationError> {
        let Response::Admit(result) = self
            .exchange(Request::Admit {
                source: source.clone(),
                planning_pin: planning_pin.clone(),
                projection: projection.clone(),
                management_dependencies: recovery_management_dependencies.unwrap_or_else(|| {
                    projection
                        .facts
                        .management_dependencies(planning_pin.control_runtime_id())
                }),
                id,
                context: context.clone(),
            })
            .await
        else {
            panic!("MV admission response changed kind")
        };
        result?;
        let mut result = None;
        self.admission.take_admitted_in(&mut result)?;
        Ok(result.expect("successful MV admission installs the original planning_pin"))
    }
    pub(crate) fn has_request(&self) -> bool {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        matches!(
            state.as_ref(),
            Some(State::Requested(_) | State::Running(_) | State::Returned(_))
        )
    }

    /// The metadata future only prepares Provider facts. Schema creation and
    /// all application projection below execute in the original CPU turn.
    pub(crate) async fn metadata(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        context: ConnectorRequestContext,
        namespace: &str,
        table: &str,
        resolution: ConnectorTableResolution,
    ) -> Result<ConnectorTableMetadata, ConnectorError> {
        let context = crate::connector::context_for_planning_pin_typed(planning_pin, context)?;
        context.original_operation_control().check_active()?;
        let request = ConnectorTableRequest {
            table: ConnectorTableIdentity {
                instance_id: planning_pin.binding().descriptor().instance_id.clone(),
                namespace: Arc::from(namespace),
                table: Arc::from(table),
            },
            resolution,
            context: context.clone(),
        };
        let Response::MetadataReady = self
            .exchange(Request::Metadata {
                planning_pin: planning_pin.clone(),
                request,
            })
            .await
        else {
            panic!("MV metadata response changed kind")
        };
        let preparation = self
            .metadata_result
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .expect("original metadata result was received before its child exited")?;
        crate::connector::schema_creation::with_schema_creation(&context, |creation| {
            planning_pin
                .binding()
                .metadata()
                .create_prepared_table(preparation, creation)
        })
        .map_err(crate::connector::schema_creation::connector_schema_error)
    }

    pub(crate) async fn content_statistics(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        metrics: StatisticsMetricRequest,
        context: &ConnectorRequestContext,
    ) -> Result<Option<StatisticsEvidence>, ConnectorError> {
        context.original_operation_control().check_active()?;
        let Some(data_version) = metadata.statistics_data_version.clone() else {
            return Ok(None);
        };
        if planning_pin.binding().descriptor().instance_id != *metadata.table.owner() {
            return Err(ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::CorruptData,
                "MV content statistics metadata belongs to another connector",
            ));
        }
        let context =
            crate::connector::context_for_planning_pin_typed(planning_pin, context.clone())?;
        let source = metadata.source_read_facts().ok_or_else(|| {
            ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::CorruptData,
                "MV statistics have no original source observation",
            )
        })?;
        let Response::ContentStatistics(result) = self
            .exchange(Request::ContentStatistics {
                planning_pin: planning_pin.clone(),
                request: StatisticsReadRequest {
                    table: metadata.table.clone(),
                    row_mutation_current: None,
                    observed_source: Some(source.clone()),
                    narrowed_read: None,
                    data_version,
                    metrics,
                    context,
                },
            })
            .await
        else {
            panic!("MV content statistics response changed kind");
        };
        match result {
            Ok(evidence) => Ok(Some(evidence)),
            Err(error)
                if matches!(
                    error.kind(),
                    novarocks_connector_types::ConnectorErrorKind::Unsupported
                        | novarocks_connector_types::ConnectorErrorKind::NotFound
                ) =>
            {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    pub(crate) async fn complete_table_observation(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        original: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<ConnectorTablePreparation, ConnectorError> {
        context.original_operation_control().check_active()?;
        let Response::MetadataReady = self
            .exchange(Request::CompleteTableObservation {
                planning_pin: planning_pin.clone(),
                original: original.clone(),
                context,
            })
            .await
        else {
            panic!("MV complete observation response changed kind")
        };
        self.metadata_result
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .expect("original metadata result preceded its child exit")
    }

    pub(crate) async fn view_capabilities(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        context: ConnectorRequestContext,
    ) -> Result<novarocks_connector_api::connector::ConnectorViewCapabilities, ConnectorError> {
        let context = crate::connector::context_for_planning_pin_typed(planning_pin, context)?;
        context.original_operation_control().check_active()?;
        planning_pin.binding().view_metadata().ok_or_else(|| {
            ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::Unsupported,
                "connector generation does not declare view metadata capability",
            )
        })?;
        let Response::ViewCapabilities(result) = self
            .exchange(Request::ViewCapabilities {
                planning_pin: planning_pin.clone(),
                context,
            })
            .await
        else {
            panic!("MV view capability response changed kind")
        };
        result
    }

    pub(crate) async fn preflight_view_replacement(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        operation: novarocks_connector_api::connector::ConnectorMaterializedViewMutation,
        context: ConnectorRequestContext,
    ) -> Result<Arc<[novarocks_connector_api::connector::ConnectorViewColumn]>, ConnectorError> {
        let context = crate::connector::context_for_planning_pin_typed(planning_pin, context)?;
        context.original_operation_control().check_active()?;
        planning_pin.binding().view_metadata().ok_or_else(|| {
            ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::Unsupported,
                "connector generation does not declare view metadata capability",
            )
        })?;
        let Response::ViewReplacePreflight(result) = self
            .exchange(Request::ViewReplacePreflight {
                planning_pin: planning_pin.clone(),
                operation,
                context,
            })
            .await
        else {
            panic!("MV view replacement preflight changed response kind");
        };
        result
    }

    pub(crate) async fn current_view(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        request: novarocks_connector_api::connector::ConnectorViewRequest,
    ) -> Result<Option<novarocks_connector_api::connector::ConnectorCurrentView>, ConnectorError> {
        let context =
            crate::connector::context_for_planning_pin_typed(planning_pin, request.context)?;
        context.original_operation_control().check_active()?;
        planning_pin.binding().view_metadata().ok_or_else(|| {
            ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::Unsupported,
                "connector generation does not declare view metadata capability",
            )
        })?;
        let Response::CurrentView(result) = self
            .exchange(Request::CurrentView {
                planning_pin: planning_pin.clone(),
                request: novarocks_connector_api::connector::ConnectorViewRequest {
                    view: request.view,
                    context,
                },
            })
            .await
        else {
            panic!("MV Current view response changed kind")
        };
        *result
    }

    pub(crate) async fn view_metadata(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        identity: ConnectorTableIdentity,
        context: ConnectorRequestContext,
    ) -> Result<novarocks_connector_api::connector::ConnectorViewMetadataValue, ConnectorError> {
        let context = crate::connector::context_for_planning_pin_typed(planning_pin, context)?;
        context.original_operation_control().check_active()?;
        let capability = planning_pin.binding().view_metadata().ok_or_else(|| {
            ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::Unsupported,
                "connector generation does not declare view metadata capability",
            )
        })?;
        let Response::ViewMetadataReady = self
            .exchange(Request::ViewMetadata {
                planning_pin: planning_pin.clone(),
                request: novarocks_connector_api::connector::ConnectorViewRequest {
                    view: novarocks_connector_api::connector::ConnectorViewIdentity {
                        instance_id: identity.instance_id,
                        namespace: identity.namespace,
                        view: identity.table,
                    },
                    context: context.clone(),
                },
            })
            .await
        else {
            panic!("MV view response changed kind")
        };
        let preparation = self
            .view_result
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .expect("original view result was received before its child exited")?;
        crate::connector::schema_creation::with_schema_creation(&context, |creation| {
            capability.create_prepared_view(preparation, creation)
        })
        .map_err(crate::connector::schema_creation::connector_schema_error)
    }

    pub(crate) fn captured_sources(&self) -> Arc<CapturedRefreshSources> {
        Arc::clone(&self.sources)
    }

    pub(crate) async fn source_read(
        &self,
        source: &IcebergMvCorePorts,
        planning_pin: &ConnectorControlPlanningPin,
        request: ConnectorReadSourcePreparationRequest,
        context: ConnectorRequestContext,
    ) -> Result<ConnectorPreparedSourceRead, MvApplicationError> {
        let context = crate::connector::context_for_planning_pin_typed(planning_pin, context)
            .map_err(provider_error)?;
        let Response::SourceRead(closed) = self
            .exchange(Request::SourceRead {
                source: source.clone(),
                planning_pin: planning_pin.clone(),
                request,
                context,
            })
            .await
        else {
            panic!("MV source preparation response changed kind")
        };
        receive_prepared_source_result(&self.source_result, &self.retired_originals, closed)
    }

    pub(crate) async fn source_table_metadata(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        context: ConnectorRequestContext,
        namespace: &str,
        table: &str,
    ) -> Result<ConnectorTableMetadata, ConnectorError> {
        let context = crate::connector::context_for_planning_pin_typed(planning_pin, context)?;
        context.original_operation_control().check_active()?;
        let request = ConnectorTableRequest {
            table: ConnectorTableIdentity {
                instance_id: planning_pin.binding().descriptor().instance_id.clone(),
                namespace: Arc::from(namespace),
                table: Arc::from(table),
            },
            resolution: ConnectorTableResolution::StrictBaseTable,
            context: context.clone(),
        };
        let Response::MetadataReady = self
            .exchange(Request::SourceMetadata {
                planning_pin: planning_pin.clone(),
                request,
            })
            .await
        else {
            panic!("MV source metadata response changed kind")
        };
        let preparation = self
            .metadata_result
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .expect("original metadata result preceded its child exit")?;
        crate::connector::schema_creation::with_schema_creation(&context, |creation| {
            planning_pin
                .binding()
                .metadata()
                .create_prepared_table(preparation, creation)
        })
        .map_err(crate::connector::schema_creation::connector_schema_error)
    }
}

pub(crate) fn provider_error_kind(error: &ConnectorError) -> MvApplicationErrorKind {
    if error.kind() == novarocks_connector_types::ConnectorErrorKind::Unavailable {
        MvApplicationErrorKind::Unavailable
    } else {
        MvApplicationErrorKind::Engine
    }
}
pub(crate) fn provider_error(error: ConnectorError) -> MvApplicationError {
    MvApplicationError::from_connector(provider_error_kind(&error), error)
}
pub(crate) fn contract_error(message: impl Into<String>) -> MvApplicationError {
    MvApplicationError::new(MvApplicationErrorKind::InvalidRequest, message)
}

fn work_error_kind(
    error: &novarocks_workload_control::WorkError,
) -> novarocks_connector_types::ConnectorErrorKind {
    use novarocks_failure_types::{FailureClass, FailureProjection};
    use novarocks_connector_types::ConnectorErrorKind as Kind;
    match error.failure_fact().class() {
        FailureClass::Resource => Kind::ResourceExhausted,
        FailureClass::Control => Kind::Interrupted,
        FailureClass::Data | FailureClass::Representation => Kind::CorruptData,
        FailureClass::Dependency => Kind::Unavailable,
        FailureClass::Unsupported => Kind::Unsupported,
        FailureClass::Invariant | FailureClass::Unexpected => Kind::Internal,
    }
}

#[cfg(test)]
fn repository_error(error: novarocks_mv::repository::MvRepositoryError) -> MvApplicationError {
    let message = error.to_string();
    let cause = error
        .original_failure()
        .cloned()
        .unwrap_or_else(|| novarocks_failure_types::SharedFailureCause::new(error));
    MvApplicationError::new(MvApplicationErrorKind::Engine, message).with_original_failure(cause)
}
fn query_error(error: novarocks_query::session_error::QueryServiceError) -> MvApplicationError {
    let mut result = MvApplicationError::new(MvApplicationErrorKind::Engine, error.to_string());
    if let Some(cause) = error.failure_cause() {
        result = result.with_original_failure(cause.clone());
    }
    result
}
fn projection_error(error: novarocks_mv::readiness::MvProjectionError) -> MvApplicationError {
    let mut result = MvApplicationError::new(MvApplicationErrorKind::Engine, error.to_string());
    if let Some(cause) = error.original_failure() {
        result = result.with_original_failure(cause.clone());
    }
    result
}
pub(crate) fn document_error(
    error: novarocks_mv::persistence::documents::MvDocumentError,
) -> MvApplicationError {
    query_error(crate::mv::domain::readiness::document_application_error(
        error,
    ))
}

struct RetainedLoan<'a> {
    original: &'a MvRefreshPreparationIo,
    values: Option<Vec<Retained>>,
}
impl Drop for RetainedLoan<'_> {
    fn drop(&mut self) {
        let values = self
            .values
            .take()
            .expect("MV retained loan owns its values");
        let mut slot = self
            .original
            .retired_originals
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        assert!(slot.is_none(), "MV retained loan restored twice");
        *slot = Some(values);
    }
}
impl MvRefreshPreparationIo {
    fn retained_loan(&self) -> RetainedLoan<'_> {
        let values = self
            .retired_originals
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .expect("MV retained custody has one original driver");
        RetainedLoan {
            original: self,
            values: Some(values),
        }
    }
    pub(crate) fn local_health_failure(
        &self,
    ) -> Option<novarocks_query::api::StatementBackendHealthFailure> {
        for registration in self.current_registrations() {
            if let Some(health) = registration.local_health_failure() {
                return Some(health);
            }
        }
        let scan_cpu = self
            .source_result
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|received| Arc::clone(&received.cpu));
        if let Some(cpu) = scan_cpu
            && let Some(cause) = cpu.local_failure()
        {
            return Some(
                novarocks_query::api::StatementBackendHealthFailure::actual_exit_unproven(
                    "MV metadata CPU original exit is unproven",
                    cause,
                ),
            );
        }
        let loan = self.retained_loan();
        for retained in loan.values.as_ref().unwrap() {
            if let Some(cause) = retained.cpu.local_failure() {
                return Some(
                    novarocks_query::api::StatementBackendHealthFailure::actual_exit_unproven(
                        "MV metadata CPU original exit is unproven",
                        cause,
                    ),
                );
            }
        }
        None
    }

    pub(crate) fn reset_foreign_exit_unproven(&self) -> bool {
        self.reset_effects.foreign_exit_unproven()
            || self.reset_state_receiving.foreign_exit_unproven()
    }

    pub(crate) fn reset_effect(
        &self,
    ) -> Option<novarocks_query::api::StatementExternalEffectDisposition> {
        novarocks_query::api::StatementExternalEffectDisposition::combine(
            self.reset_state_receiving.effect(),
            self.reset_effects.effect(),
        )
    }
    /// Original Action calls this after its reader CPU job actually joined.
    /// A dropped borrower does not drop a running Provider operation or owner.
    pub(crate) fn poll_closed(
        self: &Arc<Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), novarocks_query::api::StatementBackendHealthFailure>> {
        if self.poisoned.load(Ordering::Acquire) {
            return Poll::Pending;
        }
        let running = {
            let slot = self.state.lock().unwrap_or_else(|e| e.into_inner());
            matches!(slot.as_ref(), Some(State::Running(_)))
        };
        if running && self.poll_io(cx).is_pending() {
            return Poll::Pending;
        }
        if let Ok(mut reset) = self.reset_state.try_lock()
            && let Some((creator, _)) = reset.as_mut()
            && creator.poll_closed(cx).is_pending()
        {
            return Poll::Pending;
        }
        let mut loan = self.loan();
        // Unstarted requests have no child or physical action. Withdrawal is
        // outside the slot lock; already running requests were drained above.
        if matches!(loan.state.as_ref(), Some(State::Requested(_))) {
            let retired = loan.state.replace(State::Idle);
            drop(retired);
        }
        let scan_cpu = self
            .source_result
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|received| Arc::clone(&received.cpu));
        if let Some(cpu) = scan_cpu {
            match cpu.poll_closed(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => {
                    return Poll::Ready(Err(
                        novarocks_query::api::StatementBackendHealthFailure::actual_exit_unproven(
                            "MV metadata CPU close is unproven",
                            cpu.local_failure().unwrap_or_else(|| Arc::new(error)),
                        ),
                    ));
                }
                Poll::Ready(Ok(())) => {}
            }
            if let Some(cause) = cpu.local_failure() {
                return Poll::Ready(Err(
                    novarocks_query::api::StatementBackendHealthFailure::actual_exit_unproven(
                        "MV metadata CPU original exit is unproven",
                        cause,
                    ),
                ));
            }
        }
        drop(loan);
        let retained = self.retained_loan();
        for item in retained.values.as_ref().unwrap() {
            match item.cpu.poll_closed(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => {
                    return Poll::Ready(Err(
                        novarocks_query::api::StatementBackendHealthFailure::actual_exit_unproven(
                            "MV metadata CPU close is unproven",
                            item.cpu.local_failure().unwrap_or_else(|| Arc::new(error)),
                        ),
                    ));
                }
                Poll::Ready(Ok(())) => {}
            }
            if let Some(cause) = item.cpu.local_failure() {
                return Poll::Ready(Err(
                    novarocks_query::api::StatementBackendHealthFailure::actual_exit_unproven(
                        "MV metadata CPU original exit is unproven",
                        cause,
                    ),
                ));
            }
        }
        drop(retained);
        for registration in self.current_registrations() {
            let _ = registration.poll_progress(cx);
            if registration.poll_capture_closed(cx).is_pending() {
                return Poll::Pending;
            }
            if let Some(health) = registration.local_health_failure() {
                return Poll::Ready(Err(health));
            }
        }
        // Original source owners remain here until the containing Action has
        // received this proof and actually disposes this Source outside locks.
        Poll::Ready(Ok(()))
    }

    fn current_registrations(&self) -> impl Iterator<Item = &CurrentProjectionCapture> {
        std::iter::once(self.registration.as_ref())
            .chain(self.marker_registration.get().map(Arc::as_ref))
    }
}

#[cfg(test)]
mod repository_original_cause_tests {
    use super::*;
    use novarocks_failure_types::FailureProjection;
    use novarocks_state_store::{
        StateStoreError, StateStoreErrorKind, StateStoreExecutionContext,
        StateStoreExecutionFailure, StateStoreExecutionRequests, StateStoreReadExecution,
    };
    use std::sync::atomic::AtomicUsize;

    struct RefusedRequests {
        cause: StateStoreExecutionFailure,
        reads: AtomicUsize,
    }
    impl StateStoreReadExecution for RefusedRequests {
        fn read_transaction_context(
            &self,
        ) -> Result<StateStoreExecutionContext, StateStoreExecutionFailure> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            Err(self.cause.clone())
        }
    }
    impl StateStoreExecutionRequests for RefusedRequests {
        fn write_operation_context(
            &self,
        ) -> Result<StateStoreExecutionContext, StateStoreExecutionFailure> {
            panic!("the original repository read must not request a write context")
        }
    }

    #[tokio::test]
    async fn repository_read_keeps_the_original_request_refusal_identity() {
        // Reuse the real repository and its original request-local read entry.
        // This is a pre-begin API refusal, not a physical SQLite/QB exit test.
        let (_product, repository) = crate::mv::domain::test_admission::keyed_product().await;
        let cause = StateStoreError::new(
            StateStoreErrorKind::Cancelled,
            "original repository read owner is stopped",
        )
        .into_original_failure();
        let requests = RefusedRequests {
            cause: cause.clone(),
            reads: AtomicUsize::new(0),
        };
        let target = novarocks_mv::product::MvTarget::from_parts(Some("ice"), "sales", "orders");
        let error = match repository
            .in_requests(&requests)
            .find_keyed_by_target(&target)
            .await
        {
            Err(error) => error,
            Ok(payload) => {
                drop(payload);
                panic!("the actual request refusal must reach the repository boundary");
            }
        };
        assert_eq!(requests.reads.load(Ordering::SeqCst), 1);
        assert_eq!(error.original_failure(), Some(&cause));
        let projected = repository_error(error);
        assert_eq!(projected.kind(), MvApplicationErrorKind::Engine);
        assert_eq!(projected.original_failure(), Some(&cause));
        assert_eq!(
            projected.original_failure().unwrap().failure_fact(),
            cause.failure_fact()
        );
        assert!(
            projected
                .original_failure()
                .unwrap()
                .downcast_ref::<StateStoreError>()
                .is_some()
        );
        assert_eq!(projected.clone().original_failure(), Some(&cause));
    }

    #[test]
    fn repository_local_refusal_captures_its_actual_author_once() {
        let error = novarocks_mv::repository::MvRepositoryError::new(
            novarocks_mv::repository::MvRepositoryErrorKind::Corruption,
            "actual local repository codec refusal",
        );
        let fact = error.failure_fact();
        let projected = repository_error(error.clone());
        let cause = projected.original_failure().unwrap();
        assert_eq!(
            cause.downcast_ref::<novarocks_mv::repository::MvRepositoryError>(),
            Some(&error)
        );
        assert_eq!(cause.failure_fact(), fact);
        assert_eq!(projected.clone().original_failure(), Some(cause));
    }
}

#[cfg(test)]
mod source_receiving_transition_tests {
    use super::*;
    use novarocks_failure_types::FailureProjection;
    use novarocks_connector_types::{ConnectorErrorKind, ConnectorInstanceId, ConnectorProviderBindingKey, ProviderBindingEpoch};
    use novarocks_connector_api::connector::ProviderMetadataCpuInput;

    // This test begins after the real CPU response. It proves the receiving
    // transition, not worker execution or close; no method may invent that proof.
    struct NeverCpu;
    impl ProviderMetadataCpuPort for NeverCpu {
        fn submit_metadata_in(
            &self,
            _: &mut Option<ProviderMetadataCpuInput>,
        ) -> Result<(), ConnectorError> {
            panic!("receiving must not submit CPU work")
        }
        fn poll_finished(&self, _: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
            panic!("receiving must not select CPU outcomes")
        }
        fn poll_closed(&self, _: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
            panic!("receiving must not manufacture CPU close")
        }
        fn local_failure(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
            panic!("receiving must not consume original health")
        }
    }
    #[test]
    fn late_close_failure_preserves_raw_business_fact_and_original_source_until_real_release() {
        let raw = ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "original source data failure",
        );
        let late = ConnectorError::new(ConnectorErrorKind::Unavailable, "later unproven CPU close");
        let held = Arc::new(());
        let weak = Arc::downgrade(&held);
        let owner = novarocks_connector_api::connector::ConnectorProcessLocalPayload::new(
            ConnectorProviderBindingKey {
                instance_id: ConnectorInstanceId::parse("ice").unwrap(),
                incarnation: ProviderBindingEpoch::from_bytes([7; 16]),
            },
            held,
        );
        let receiving = Mutex::new(Some(SourceReceiving {
            result: Some(Err(raw.clone())),
            owner: Some(owner),
            cpu: Arc::new(NeverCpu),
        }));
        let retired = Mutex::new(Some(Vec::new()));
        let error = receive_prepared_source_result(&receiving, &retired, Err(late)).unwrap_err();
        assert_eq!(
            error.original_failure().unwrap().failure_fact(),
            raw.failure_fact()
        );
        assert!(receiving.lock().unwrap().as_ref().unwrap().owner.is_some());
        assert!(retired.lock().unwrap().as_ref().unwrap().is_empty());
        assert!(weak.upgrade().is_some());
        // An independently observed real close permits transfer, not early Source disposal.
        let error = receive_prepared_source_result(&receiving, &retired, Ok(())).unwrap_err();
        assert_eq!(
            error.original_failure().unwrap().failure_fact(),
            raw.failure_fact()
        );
        assert!(receiving.lock().unwrap().is_none());
        assert_eq!(retired.lock().unwrap().as_ref().unwrap().len(), 1);
        assert!(weak.upgrade().is_some());
        drop(retired.into_inner().unwrap());
        assert!(weak.upgrade().is_none());
    }
    #[test]
    fn preflight_refusal_needs_no_raw_receipt_or_original_source() {
        let error = ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "source rejected before start",
        );
        let receiving = Mutex::new(None);
        let retired = Mutex::new(Some(Vec::new()));
        let actual =
            receive_prepared_source_result(&receiving, &retired, Err(error.clone())).unwrap_err();
        assert_eq!(
            actual.original_failure().unwrap().failure_fact(),
            error.failure_fact()
        );
        assert!(receiving.lock().unwrap().is_none());
        assert!(retired.lock().unwrap().as_ref().unwrap().is_empty());
    }
}
