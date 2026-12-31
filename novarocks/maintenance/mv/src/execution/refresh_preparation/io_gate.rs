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
use novarocks_query::statement_workers::{StatementWorkers, WorkerRequirement, WorkerWaitError};
use std::future::Future;
use std::num::NonZeroU32;
use std::pin::Pin;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::task::{Context, Poll};

use crate::domain::application::{MvApplicationError, MvApplicationErrorKind};
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorMetadataCpuPort, ConnectorMvPartitionRemoval,
    ConnectorOriginalResultScope, ConnectorRequestContext, ConnectorTableMetadata,
    ConnectorTablePreparation, ConnectorTableRequest, ConnectorTableResolution,
    StatisticsReadRequest,
};
use novarocks_connector_types::{ConnectorError, ConnectorTableIdentity};
use novarocks_connector_types::{StatisticsEvidence, StatisticsMetricRequest};

use super::captured_sources::CapturedRefreshSources;
use crate::activity::MvActivityRegistration;
/// Concrete inputs only. There is no callback or caller-supplied future.
use crate::domain::iceberg_refresh::IcebergMvCorePorts;
use crate::domain::staged_create::{
    AdmittedMvPublication, CurrentBindingCapture, MvPublicationAdmissionReceiving,
};
use crate::persistence::keyed_documents::{
    MvKeyedDocumentProjection, MvKeyedObservedCurrentDocuments,
};
use novarocks_connector_api::connector::document_storage::{
    ConnectorDocumentStorage, KeyedDocumentObservationRequest,
};
use novarocks_connector_api::connector::read_stack::{
    ConnectorMvTargetPartitionSelection, ConnectorPreparedSourceRead,
    ConnectorReadSourcePreparationRequest,
};
use novarocks_sql::compiler::SqlCompileError;

#[expect(
    clippy::large_enum_variant,
    reason = "The complete request stays in the original Arc-owned gate slot and its single loan, then moves into the existing boxed operation; inline variants avoid another request allocation."
)]
enum Request {
    TableChanges {
        need: Box<novarocks_sql::compiler::TableChangesNeed>,
        selectors: Box<novarocks_sql::compiler::TableChangesSelectors>,
        source: IcebergMvCorePorts,
        bindings: Arc<crate::bindings::QueryTableBindingStore>,
        context: ConnectorRequestContext,
    },
    AwaitWorkers,
    ObserveCurrent {
        documents: ConnectorDocumentStorage,
        request: KeyedDocumentObservationRequest,
        public: Arc<novarocks_connector_types::ConnectorCurrentView>,
    },
    ReadPolicies {
        needs: Vec<novarocks_sql::compiler::CatalogRelationNeed>,
        source: IcebergMvCorePorts,
        bindings: Arc<crate::bindings::QueryTableBindingStore>,
        context: ConnectorRequestContext,
    },
    CompleteViewOwners {
        facts: Vec<novarocks_sql::compiler::CatalogRelationFact>,
        groups: Arc<dyn novarocks_access_control::UserGroups>,
        stop: novarocks_resource_api::stop::StopToken,
    },
    CheckAccess {
        records: Box<[novarocks_sql::compiler::AccessRecord]>,
        access: novarocks_access_control::StatementAccess,
        stop: novarocks_resource_api::stop::StopToken,
    },
    PreparePartitionRemoval {
        documents: ConnectorDocumentStorage,
        table: ConnectorTableMetadata,
        selection: ConnectorMvTargetPartitionSelection,
        context: ConnectorRequestContext,
    },
    #[cfg(novarocks_dev_controls)]
    AggregateStateObservedBarrier,
    ResetStorage {
        planning: ConnectorControlPlanningPin,
        observed: Box<MvKeyedObservedCurrentDocuments>,
        operation_id: novarocks_connector_types::ConnectorMutationOperationId,
        operation: novarocks_connector_api::connector::ConnectorCatalogMutationOperation,
        cleanup: Box<super::reset_io::ResetAggregateCleanup>,
        context: ConnectorRequestContext,
    },
    CreateResetState {
        locations: (
            novarocks_connector_api::connector::ConnectorMvStorageLocations,
            novarocks_connector_types::ConnectorStorageLocation,
        ),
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
        planning_pin: ConnectorControlPlanningPin,
        projection: MvKeyedDocumentProjection,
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
    TableChanges(
        Result<
            novarocks_catalog::completion_facts::table_changes::PreparedChangeRead,
            SqlCompileError,
        >,
    ),
    AwaitWorkers(Result<NonZeroU32, WorkerWaitError>),
    ObserveCurrent(Box<Result<MvKeyedObservedCurrentDocuments, MvApplicationError>>),
    ReadPolicies(Result<Vec<novarocks_sql::compiler::CatalogRelationFact>, SqlCompileError>),
    CompleteViewOwners(Result<Vec<novarocks_sql::compiler::CatalogRelationFact>, SqlCompileError>),
    CheckAccess(Result<(), SqlCompileError>),
    PreparePartitionRemoval(Result<ConnectorMvPartitionRemoval, ConnectorError>),
    #[cfg(novarocks_dev_controls)]
    AggregateStateObservedBarrier(Result<(), MvApplicationError>),
    ResetStorage(Result<(), MvApplicationError>),
    CreateResetState(
        Box<Result<super::super::create_publication::CreatedAggregateState, MvApplicationError>>,
    ),
    Admit(Result<(), MvApplicationError>),
    ContentStatistics(Result<StatisticsEvidence, ConnectorError>),
    MetadataReady,
    ViewMetadataReady,
    ViewCapabilities(Result<novarocks_connector_types::ConnectorViewCapabilities, ConnectorError>),
    ViewReplacePreflight(
        Result<Arc<[novarocks_connector_types::ConnectorViewColumn]>, ConnectorError>,
    ),
    CurrentView(
        Box<Result<Option<novarocks_connector_types::ConnectorCurrentView>, ConnectorError>>,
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

pub struct MvRefreshPreparationServices {
    pub workers: Arc<StatementWorkers>,
    pub view_owners: novarocks_query::admitted_query_context::ViewOwners,
    pub cpu: novarocks_query::internal_result_cpu::InternalResultCpu,
    pub scope: novarocks_query::cancellation::deadlines::StatementContext,
    pub window: novarocks_query_results::ResultWindowAlias,
    pub cancellation: novarocks_query::cancellation::QueryCancellationView,
    pub runtime: tokio::runtime::Handle,
    pub wake: Arc<dyn novarocks_query::wake::StatusIntakeWake>,
}
struct SourceReceiving {
    result: Option<Result<ConnectorPreparedSourceRead, ConnectorError>>,
    owner: Option<novarocks_connector_api::connector::ConnectorProcessLocalPayload>,
    cpu: Arc<dyn ConnectorMetadataCpuPort>,
}
// The actual Connector future only borrows the opaque-owner slot. Unwind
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
    cpu: Arc<dyn ConnectorMetadataCpuPort>,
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
        return Err(connector_error(original.cloned().unwrap_or(close_error)));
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
    result.map_err(connector_error)
}

#[cfg(novarocks_dev_controls)]
#[derive(Clone)]
struct SourceWindowControl {
    controls: Arc<crate::test_controls::MvTestControls>,
    target: novarocks_sql::planning::mv::SqlMvTarget,
}

mod cost_evidence;

pub struct MvRefreshPreparationIo {
    cost_evidence: Mutex<Option<cost_evidence::Evidence>>,
    pub(super) statement_time: Option<novarocks_scalar_types::StatementTimeEnvironment>,
activity:Option<MvActivityRegistration>,
    state: Mutex<Option<State>>,
    poisoned: AtomicBool,
    retired_originals: Mutex<Option<Vec<Retained>>>,
    services: Arc<MvRefreshPreparationServices>,
    original: ConnectorOriginalResultScope,
    admission: Arc<MvPublicationAdmissionReceiving>,
    registration: Arc<CurrentBindingCapture>,
    reset_effects: Arc<super::reset_io::ResetEffects>,
    reset_state_receiving: Arc<crate::domain::staged_create::create_original::private_aggregate_create::PrivateAggregateCreateReceiving>,
    reset_state: Arc<tokio::sync::Mutex<Option<(
        crate::domain::staged_create::create_original::private_aggregate_create::PrivateAggregateCreate,
        novarocks_connector_api::connector::ConnectorStagedCreateSession,
    )>>>,
    metadata_result: Mutex<Option<Result<ConnectorTablePreparation, ConnectorError>>>,
    view_result:
        Mutex<Option<Result<novarocks_connector_api::connector::ConnectorViewPreparation, ConnectorError>>>,
    source_result: Mutex<Option<SourceReceiving>>,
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
    /// The original statement that this preparation belongs to.
    pub fn cancellation(&self) -> &novarocks_query::cancellation::QueryCancellationView {
        &self.services.cancellation
    }

    /// Wait for the statement's workers in the I/O slot, outside the CPU job.
    pub async fn wait_for_workers(
        &self,
    ) -> Result<novarocks_sql::compiler::OptimizerWorkerCount, MvApplicationError> {
        let Response::AwaitWorkers(result) = self.exchange(Request::AwaitWorkers).await else {
            panic!("MV worker wait response changed kind");
        };
        result
            .map(|workers| novarocks_sql::compiler::OptimizerWorkerCount::new(Some(workers)))
            .map_err(MvApplicationError::from_worker_wait)
    }

    /// The current worker count, for a preparation that only describes a plan.
    pub fn current_workers(
        &self,
    ) -> Result<novarocks_sql::compiler::OptimizerWorkerCount, MvApplicationError> {
        self.services
            .workers
            .current()
            .map(novarocks_sql::compiler::OptimizerWorkerCount::new)
            .map_err(|error| MvApplicationError::from_worker_wait(WorkerWaitError::Topology(error)))
    }

    pub fn new(
        services: MvRefreshPreparationServices,
        original: ConnectorOriginalResultScope,
    ) -> Self {
        Self {
            activity: None,
            cost_evidence: Mutex::new(None),
            statement_time: None,
            state: Mutex::new(Some(State::Idle)),
            poisoned: AtomicBool::new(false),
            retired_originals: Mutex::new(Some(Vec::new())),
            services: Arc::new(services),
            original,
            admission: Arc::new(MvPublicationAdmissionReceiving::new()),
            registration: Arc::new(CurrentBindingCapture::new()),
            reset_effects: Default::default(),
            reset_state_receiving: Default::default(),
            reset_state: Default::default(),
            metadata_result: Mutex::new(None),
            view_result: Mutex::new(None),
            source_result: Mutex::new(None),
            sources: Arc::new(CapturedRefreshSources::default()),
            #[cfg(novarocks_dev_controls)]
            source_window_control: None,
        }
    }

    pub fn with_activity(mut self, activity: MvActivityRegistration) -> Self {
        self.activity = Some(activity);
        self
    }
    pub fn activity(&self) -> Option<&MvActivityRegistration> {
        self.activity.as_ref()
    }
    pub fn protect(
        &self,
        table: &novarocks_connector_types::ConnectorTableIdentity,
        object: &novarocks_connector_types::ConnectorTableObjectId,
    ) {
        if let Some(activity) = self.activity() {
            activity.protect(table, object);
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub fn with_source_window_control(
        mut self,
        controls: Option<Arc<crate::test_controls::MvTestControls>>,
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
    pub async fn aggregate_state_observed(&self) -> Result<(), MvApplicationError> {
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

    pub(crate) async fn reset_storage(
        &self,
        planning: &ConnectorControlPlanningPin,
        observed: &MvKeyedObservedCurrentDocuments,
        operation_id: novarocks_connector_types::ConnectorMutationOperationId,
        operation: novarocks_connector_api::connector::ConnectorCatalogMutationOperation,
        cleanup: super::reset_io::ResetAggregateCleanup,
        context: ConnectorRequestContext,
    ) -> Result<(), MvApplicationError> {
        let Response::ResetStorage(result) = self
            .exchange(Request::ResetStorage {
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
        locations: (
            novarocks_connector_api::connector::ConnectorMvStorageLocations,
            novarocks_connector_types::ConnectorStorageLocation,
        ),
        layout: &novarocks_sql::planning::mv_aggregate_layout::SqlMvAggregateStateTableLayout,
        operation: novarocks_connector_types::ConnectorMutationOperationId,
        properties: Arc<novarocks_query::sql::session::registry::SessionPropertyInputs>,
        context: ConnectorRequestContext,
    ) -> Result<super::super::create_publication::CreatedAggregateState, MvApplicationError> {
        let origin =
            novarocks_connector_types::LakePublicationId::try_from_bytes(operation.to_bytes())
                .map_err(connector_error)?;
        let Response::CreateResetState(result) = self
            .exchange(Request::CreateResetState {
                locations,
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
    pub fn poll_io(self: &Arc<Self>, cx: &mut Context<'_>) -> Poll<()> {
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
            let operation: Operation = Box::pin(async move {
                match request {
                    Request::AwaitWorkers => Response::AwaitWorkers(
                        services.workers.ready(WorkerRequirement::Configured).await,
                    ),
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
                    Request::ObserveCurrent {
                        documents,
                        request,
                        public,
                    } => {
                        let result = crate::domain::lake_rebuild::reread_view_storage(
                            &documents, request, &public,
                        )
                        .await
                        .map_err(document_error);
                        Response::ObserveCurrent(Box::new(result))
                    }
                    Request::TableChanges {
                        need,
                        selectors,
                        source,
                        bindings,
                        context,
                    } => {
                        let result = async {
                            let session =
                                novarocks_query::preparation::request::connector_session(&context)
                                    .map_err(SqlCompileError::Compilation)?;
                            novarocks_catalog::completion_facts::table_changes::prepare_change_read(
                                &bindings,
                                &need,
                                &selectors,
                                &context,
                                &session,
                                source.catalog_application(),
                                source.connector_control_host(),
                            )
                            .await
                        }
                        .await;
                        Response::TableChanges(result)
                    }
                    Request::ReadPolicies {
                        needs,
                        source,
                        bindings,
                        context,
                    } => {
                        use novarocks_catalog::completion_facts::{
                            caller_access, policies::PolicyReader,
                        };
                        let result = async {
                            let access = caller_access(&context, source.connector_control_host().access_control())?;
                            let groups = source.connector_control_host().user_groups();
                            let control = novarocks_query::preparation::planning::sql_compile_control_from_connector_request(&context);
                            PolicyReader {
                                access: &access,
                                groups: groups.as_ref(),
                                identities: &services.view_owners,
                                stop: context.stop(),
                            }.resolve(|facts, request| {
                                let candidates = facts.catalog_candidates(&request.relation, &control)?;
                                if !candidates.is_empty() {
                                    facts.qualifications = bindings.observe_catalog_qualifications(&candidates, source.catalog_application())?;
                                }
                                Ok(())
                            }, &needs).await
                        }.await;
                        Response::ReadPolicies(result)
                    }
                    Request::CompleteViewOwners {
                        mut facts,
                        groups,
                        stop,
                    } => Response::CompleteViewOwners(
                        novarocks_query::preparation::access_checks::complete_view_owners(
                            &mut facts,
                            &services.view_owners,
                            groups.as_ref(),
                            &stop,
                        )
                        .await
                        .map(|()| facts),
                    ),
                    Request::CheckAccess {
                        records,
                        access,
                        stop,
                    } => {
                        use novarocks_query::preparation::access_checks::check_access_record;
                        let mut result = Ok(());
                        for record in &records {
                            result = check_access_record(&stop, &access, record).await;
                            if result.is_err() {
                                break;
                            }
                        }
                        Response::CheckAccess(result)
                    }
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
                    Request::ResetStorage {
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
                                &planning,
                                &observed,
                                operation_id,
                                operation,
                                context,
                                &effects,
                                *cleanup,
                            )
                            .await,
                        )
                    }
                    Request::CreateResetState {
                        locations,
                        source,
                        planning,
                        table,
                        object,
                        layout,
                        origin,
                        properties,
                        context,
                    } => {
                        use crate::domain::staged_create::create_original::private_aggregate_create::{
                            PrivateAggregateCreate, PrivateAggregateCreateInput,
                        };
                        let gate = original_gate
                            .upgrade()
                            .expect("original MV gate outlives private state creation");
                        let original = gate.reset_state.clone();
                        let receiving = gate.reset_state_receiving.clone();
                        let activity = gate.activity().cloned();
                        drop(gate);
                        let result = async {
                            let staged = planning
                                .derive_staged_create_lease()
                                .map_err(connector_error)?;
                            let documents = planning
                                .derive_document_storage_lease()
                                .map_err(connector_error)?;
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
                                        activity: activity.as_ref().ok_or_else(|| {
                                            contract_error("MV reset has no registered activity")
                                        })?,
                                        host: source.connector_control_host(),
                                        planning: &planning,
                                        origin,
                                        context: &context,
                                        result_table: &table,
                                        result_object: &object,
                                        result_locations: &locations.0,
                                        view_metadata: Some(&locations.1),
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
                        planning_pin,
                        projection,
                        id,
                        context,
                    } => {
                        let result = crate::domain::staged_create::admit_mv_publication_in(
                            &planning_pin,
                            &projection,
                            id,
                            &context,
                            &admission,
                        );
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
                        // Connector future is allowed to run its destructor.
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
                            // after the reader worker joined, before Connector prepare.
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
                            .connector_control_host()
                            .read_for_planning_pin(&planning_pin)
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
                        let session = match novarocks_query::preparation::request::connector_session(
                            planning.request(),
                        ) {
                            Ok(session) => session,
                            Err(error) => {
                                return Response::SourceRead(Err(ConnectorError::new(
                                    novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
                                    error,
                                )));
                            }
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

    pub(crate) fn refresh_start_ms(&self) -> Result<u64, &'static str> {
        let start = self
            .statement_time
            .ok_or("MV refresh requires the original statement time")?
            .start;
        let seconds = u64::try_from(start.seconds())
            .map_err(|_| "MV refresh started before the Unix epoch")?;
        u64::try_from(std::time::Duration::new(seconds, start.nanos()).as_millis())
            .map_err(|_| "MV refresh start exceeds u64 milliseconds")
    }

    pub(crate) fn with_statement_time(
        mut self,
        time: Option<novarocks_scalar_types::StatementTimeEnvironment>,
    ) -> Self {
        self.statement_time = time;
        self
    }
    pub(super) fn evaluate_timestamp(
        &self,
        need: novarocks_sql::compiler::CatalogRelationNeed,
        input: &super::async_original::MvCatalogCaptureInput,
    ) -> Result<novarocks_sql::compiler::CatalogRelationNeed, MvApplicationError> {
        novarocks_query::preparation::required_constant_eval::RequiredConstantInterpreter::new(
            input.ports.sealed_functions().clone(),
            input.ports.constant_policy(),
        )
        .evaluate_timestamp(
            need,
            &self.services.scope,
            &self.services.window,
            &input.control,
        )
        .map_err(MvApplicationError::from_compile)
    }

    pub(super) async fn complete_table_changes(
        &self,
        preparation: &mut novarocks_sql::compiler::SqlCapturedCatalogPreparation,
        input: &super::async_original::MvCatalogCaptureInput,
    ) -> Result<(), MvApplicationError> {
        use novarocks_catalog::completion_facts::table_changes::PreparedChangeRead;
        use novarocks_query::planning_cpu::evaluate_change_selectors;
        use novarocks_sql::compiler::{AccessRecord, AccessTarget};
        let ports = &input.ports;
        let needs = preparation
            .prepare_mv_table_changes(
                ports.function_catalog().clone(),
                ports.sealed_functions().clone(),
                ports.constant_policy(),
                self.statement_time,
            )
            .map_err(MvApplicationError::from_compile)?;
        let interpreter =
            novarocks_query::preparation::required_constant_eval::RequiredConstantInterpreter::new(
                ports.sealed_functions().clone(),
                ports.constant_policy(),
            );
        let mut facts = Vec::with_capacity(needs.len());
        for need in &needs {
            if need.is_query() {
                return Err(connector_error(ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::Unsupported,
                    "Opaque table queries are not supported in materialized view refresh",
                )));
            }
            // Nested calls produce ordered access records in the owning
            // view's context. Only direct calls use the outer subject here.
            if need.requires_early_authorization() {
                let access = AccessRecord {
                    span: need.span(),
                    context: Default::default(),
                    target: AccessTarget::Function {
                        catalog: need.catalog_binding().catalog_name.as_str().to_string(),
                        schema: "system".into(),
                        function: "table_changes".into(),
                    },
                };
                self.check_definition_access(ports, &[access], &input.context)
                    .await?;
            }
            let selectors = evaluate_change_selectors(
                &interpreter,
                &self.services.scope,
                &self.services.window,
                need,
            )
            .map_err(MvApplicationError::from_compile)?;
            let Response::TableChanges(result) = self
                .exchange(Request::TableChanges {
                    need: Box::new(need.clone()),
                    selectors: Box::new(selectors.clone()),
                    source: ports.clone(),
                    bindings: input.bindings.clone(),
                    context: input.context.clone(),
                })
                .await
            else {
                panic!("MV table_changes response changed kind")
            };
            let fact = match result.map_err(MvApplicationError::from_compile)? {
                PreparedChangeRead::Known(fact) => *fact,
                PreparedChangeRead::Source(source) => {
                    let (description, binding) = *source;
                    let columns = description
                        .describe()
                        .map_err(MvApplicationError::from_compile)?;
                    binding
                        .install(&input.bindings, need, &selectors, columns)
                        .map_err(MvApplicationError::from_compile)?
                }
            };
            if need.requires_early_authorization() {
                self.check_definition_access(ports, &[fact.relation_access()], &input.context)
                    .await?;
            }
            facts.push(fact);
        }
        preparation
            .continue_table_changes(&needs, facts.into_boxed_slice())
            .map_err(MvApplicationError::from_compile)
    }

    pub(super) async fn read_policies(
        &self,
        needs: &[novarocks_sql::compiler::CatalogRelationNeed],
        input: &super::async_original::MvCatalogCaptureInput,
    ) -> Result<Vec<novarocks_sql::compiler::CatalogRelationFact>, SqlCompileError> {
        let Response::ReadPolicies(result) = self
            .exchange(Request::ReadPolicies {
                needs: needs.to_vec(),
                source: input.ports.clone(),
                bindings: input.bindings.clone(),
                context: input.context.clone(),
            })
            .await
        else {
            panic!("MV policy response changed kind")
        };
        result
    }

    pub(super) async fn complete_view_owners(
        &self,
        facts: Vec<novarocks_sql::compiler::CatalogRelationFact>,
        groups: Arc<dyn novarocks_access_control::UserGroups>,
        stop: novarocks_resource_api::stop::StopToken,
    ) -> Result<Vec<novarocks_sql::compiler::CatalogRelationFact>, SqlCompileError> {
        let Response::CompleteViewOwners(result) = self
            .exchange(Request::CompleteViewOwners {
                facts,
                groups,
                stop,
            })
            .await
        else {
            panic!("MV view owner response changed kind")
        };
        result
    }

    /// The first checked definition describes the statement. A later layout
    /// round reads the same one.
    pub(crate) fn publish_references(
        &self,
        references: novarocks_sql::compiler::StatementReferences,
    ) {
        self.services.cancellation.publish_references(references);
    }

    pub(super) async fn check_access(
        &self,
        records: Box<[novarocks_sql::compiler::AccessRecord]>,
        access: novarocks_access_control::StatementAccess,
        stop: novarocks_resource_api::stop::StopToken,
    ) -> Result<(), SqlCompileError> {
        let Response::CheckAccess(result) = self
            .exchange(Request::CheckAccess {
                records,
                access,
                stop,
            })
            .await
        else {
            panic!("MV definition access response changed kind")
        };
        result
    }

    pub async fn observe_current(
        &self,
        documents: &ConnectorDocumentStorage,
        request: KeyedDocumentObservationRequest,
        public: &Arc<novarocks_connector_types::ConnectorCurrentView>,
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
    pub async fn prepare_partition_removal(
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

    pub(crate) async fn admit(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        projection: &MvKeyedDocumentProjection,
        id: novarocks_connector_types::LakePublicationId,
        context: &ConnectorRequestContext,
    ) -> Result<AdmittedMvPublication, MvApplicationError> {
        let Response::Admit(result) = self
            .exchange(Request::Admit {
                planning_pin: planning_pin.clone(),
                projection: projection.clone(),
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
    pub fn has_request(&self) -> bool {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        matches!(
            state.as_ref(),
            Some(State::Requested(_) | State::Running(_) | State::Returned(_))
        )
    }

    /// The metadata future only prepares Connector facts. Schema creation and
    /// all application projection below execute in the original CPU turn.
    pub async fn metadata(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        context: ConnectorRequestContext,
        namespace: &str,
        table: &str,
        resolution: ConnectorTableResolution,
    ) -> Result<ConnectorTableMetadata, ConnectorError> {
        let context = novarocks_query::preparation::request::context_for_planning_pin_typed(
            planning_pin,
            context,
        )?;
        context.original_operation_control().check_active()?;
        let request = ConnectorTableRequest {
            table: ConnectorTableIdentity {
                catalog_name: planning_pin.binding().descriptor().catalog_name.clone(),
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
        novarocks_catalog::connector::schema_creation::with_schema_creation(&context, |creation| {
            planning_pin
                .binding()
                .metadata()
                .create_prepared_table(preparation, creation)
        })
        .map_err(novarocks_catalog::connector::schema_creation::connector_schema_error)
    }

    pub async fn content_statistics(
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
        if planning_pin.binding().descriptor().catalog_name != *metadata.table.owner() {
            return Err(ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::CorruptData,
                "MV content statistics metadata belongs to another connector",
            ));
        }
        let context = novarocks_query::preparation::request::context_for_planning_pin_typed(
            planning_pin,
            context.clone(),
        )?;
        let source = metadata.source_read_facts().ok_or_else(|| {
            ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::CorruptData,
                "MV statistics have no original source observation",
            )
        })?;
        if let Some(answer) = self.cost_answer(planning_pin, metadata, &context, &metrics) {
            return Ok(Some(answer));
        }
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
                    context: context.clone(),
                },
            })
            .await
        else {
            panic!("MV content statistics response changed kind");
        };
        match result {
            Ok(evidence) => {
                self.remember_cost_answer(planning_pin, metadata, &context, &evidence);
                Ok(Some(evidence))
            }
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

    pub async fn complete_table_observation(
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

    pub async fn view_capabilities(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        context: ConnectorRequestContext,
    ) -> Result<novarocks_connector_types::ConnectorViewCapabilities, ConnectorError> {
        let context = novarocks_query::preparation::request::context_for_planning_pin_typed(
            planning_pin,
            context,
        )?;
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

    pub async fn preflight_view_replacement(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        operation: novarocks_connector_api::connector::ConnectorMaterializedViewMutation,
        context: ConnectorRequestContext,
    ) -> Result<Arc<[novarocks_connector_types::ConnectorViewColumn]>, ConnectorError> {
        let context = novarocks_query::preparation::request::context_for_planning_pin_typed(
            planning_pin,
            context,
        )?;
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

    pub async fn current_view(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        request: novarocks_connector_api::connector::ConnectorViewRequest,
    ) -> Result<Option<novarocks_connector_types::ConnectorCurrentView>, ConnectorError> {
        let context = novarocks_query::preparation::request::context_for_planning_pin_typed(
            planning_pin,
            request.context,
        )?;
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

    pub async fn view_metadata(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        identity: ConnectorTableIdentity,
        context: ConnectorRequestContext,
    ) -> Result<novarocks_connector_types::ConnectorViewMetadataValue, ConnectorError> {
        let context = novarocks_query::preparation::request::context_for_planning_pin_typed(
            planning_pin,
            context,
        )?;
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
                    view: novarocks_connector_types::ConnectorViewIdentity {
                        catalog_name: identity.catalog_name,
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
        novarocks_catalog::connector::schema_creation::with_schema_creation(&context, |creation| {
            capability.create_prepared_view(preparation, creation)
        })
        .map_err(novarocks_catalog::connector::schema_creation::connector_schema_error)
    }

    pub(crate) fn captured_sources(&self) -> Arc<CapturedRefreshSources> {
        Arc::clone(&self.sources)
    }

    pub async fn source_read(
        &self,
        source: &IcebergMvCorePorts,
        planning_pin: &ConnectorControlPlanningPin,
        request: ConnectorReadSourcePreparationRequest,
        context: ConnectorRequestContext,
    ) -> Result<ConnectorPreparedSourceRead, MvApplicationError> {
        let context = novarocks_query::preparation::request::context_for_planning_pin_typed(
            planning_pin,
            context,
        )
        .map_err(connector_error)?;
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

    pub async fn source_table_metadata(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        context: ConnectorRequestContext,
        namespace: &str,
        table: &str,
    ) -> Result<ConnectorTableMetadata, ConnectorError> {
        let context = novarocks_query::preparation::request::context_for_planning_pin_typed(
            planning_pin,
            context,
        )?;
        context.original_operation_control().check_active()?;
        let request = ConnectorTableRequest {
            table: ConnectorTableIdentity {
                catalog_name: planning_pin.binding().descriptor().catalog_name.clone(),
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
        novarocks_catalog::connector::schema_creation::with_schema_creation(&context, |creation| {
            planning_pin
                .binding()
                .metadata()
                .create_prepared_table(preparation, creation)
        })
        .map_err(novarocks_catalog::connector::schema_creation::connector_schema_error)
    }
}

pub fn connector_error_kind(error: &ConnectorError) -> MvApplicationErrorKind {
    if error.kind() == novarocks_connector_types::ConnectorErrorKind::Unavailable {
        MvApplicationErrorKind::Unavailable
    } else {
        MvApplicationErrorKind::Engine
    }
}
pub fn connector_error(error: ConnectorError) -> MvApplicationError {
    MvApplicationError::from_connector(connector_error_kind(&error), error)
}
pub fn contract_error(message: impl Into<String>) -> MvApplicationError {
    MvApplicationError::new(MvApplicationErrorKind::InvalidRequest, message)
}

fn work_error_kind(
    error: &novarocks_query::statement_error::StatementError,
) -> novarocks_connector_types::ConnectorErrorKind {
    use novarocks_connector_types::ConnectorErrorKind as Kind;
    use novarocks_failure_types::{FailureClass, FailureProjection};
    match error.failure_fact().class() {
        FailureClass::Resource => Kind::ResourceExhausted,
        FailureClass::Control => Kind::Interrupted,
        FailureClass::Data | FailureClass::Representation => Kind::CorruptData,
        FailureClass::Dependency => Kind::Unavailable,
        FailureClass::Unsupported => Kind::Unsupported,
        FailureClass::Invariant | FailureClass::Unexpected => Kind::Internal,
    }
}

fn query_error(error: novarocks_query::session_error::QueryServiceError) -> MvApplicationError {
    let mut result = MvApplicationError::new(MvApplicationErrorKind::Engine, error.to_string());
    if let Some(cause) = error.failure_cause() {
        result = result.with_original_failure(cause.clone());
    }
    result
}
pub fn document_error(error: crate::persistence::documents::MvDocumentError) -> MvApplicationError {
    query_error(crate::domain::application::document_application_error(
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
    pub fn local_health_failure(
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

    pub fn reset_foreign_exit_unproven(&self) -> bool {
        self.reset_effects.foreign_exit_unproven()
            || self.reset_state_receiving.foreign_exit_unproven()
    }

    pub fn reset_effect(&self) -> Option<novarocks_query::api::StatementExternalEffectDisposition> {
        novarocks_query::api::StatementExternalEffectDisposition::combine(
            self.reset_state_receiving.effect(),
            self.reset_effects.effect(),
        )
    }
    /// Original Action calls this after its reader CPU job actually joined.
    /// A dropped borrower does not drop a running Connector operation or owner.
    pub fn poll_closed(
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

    fn current_registrations(&self) -> impl Iterator<Item = &CurrentBindingCapture> {
        std::iter::once(self.registration.as_ref())
    }
}

#[async_trait::async_trait]
impl novarocks_catalog::query_catalog::relation::RelationIo for MvRefreshPreparationIo {
    async fn metadata(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        context: ConnectorRequestContext,
        namespace: &str,
        table: &str,
        resolution: ConnectorTableResolution,
    ) -> Result<ConnectorTableMetadata, ConnectorError> {
        Self::metadata(self, planning_pin, context, namespace, table, resolution).await
    }
    async fn source_table_metadata(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        context: ConnectorRequestContext,
        namespace: &str,
        table: &str,
    ) -> Result<ConnectorTableMetadata, ConnectorError> {
        Self::source_table_metadata(self, planning_pin, context, namespace, table).await
    }
    async fn current_view(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        request: novarocks_connector_api::connector::ConnectorViewRequest,
    ) -> Result<Option<novarocks_connector_types::ConnectorCurrentView>, ConnectorError> {
        Self::current_view(self, planning_pin, request).await
    }
    async fn view_metadata(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        identity: ConnectorTableIdentity,
        context: ConnectorRequestContext,
    ) -> Result<novarocks_connector_types::ConnectorViewMetadataValue, ConnectorError> {
        Self::view_metadata(self, planning_pin, identity, context).await
    }
    async fn complete_table_observation(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        original: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<ConnectorTablePreparation, ConnectorError> {
        Self::complete_table_observation(self, planning_pin, original, context).await
    }
}

#[cfg(test)]
mod source_receiving_transition_tests {
    use super::*;
    use novarocks_connector_api::connector::ConnectorMetadataCpuInput;
    use novarocks_connector_types::{
        CatalogName, ConnectorErrorKind, LocalConnectorBindingEpoch, LocalConnectorBindingKey,
    };
    use novarocks_failure_types::FailureProjection;

    // This test begins after the real CPU response. It proves the receiving
    // transition, not worker execution or close; no method may invent that proof.
    struct NeverCpu;
    impl ConnectorMetadataCpuPort for NeverCpu {
        fn submit_metadata_in(
            &self,
            _: &mut Option<ConnectorMetadataCpuInput>,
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
            LocalConnectorBindingKey {
                catalog_name: CatalogName::parse("ice").unwrap(),
                incarnation: LocalConnectorBindingEpoch::from_bytes([7; 16]),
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
