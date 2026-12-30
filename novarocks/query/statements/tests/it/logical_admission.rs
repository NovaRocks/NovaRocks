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

//! What a caller sees when a logical execution is accepted, refused or
//! cancelled before it has a writer.

use novarocks_coordination::delivery::InternalConsumerActivation;
use novarocks_coordination::logical_source::LogicalFuture;
use novarocks_coordination_types::{AttemptActivationIdentity, ExecutionEffect};
use novarocks_execution_types::{
    OperationWaitCaps, QueryExecutionId, QueryProcessNamespace, failure::FailureProjection,
};
use novarocks_logical_execution::start::LogicalStart;
use novarocks_physical_plan::{
    FragmentBuilder, FragmentId, FragmentSink, OutputPort, PipelineDopDomain, PlanBuilder,
    PlanVersionId, ResultPort, StagePlacementPolicy,
};
use novarocks_query::cancellation::deadlines::{StatementContext, StatementService};
use novarocks_query::test_support::AdmittedQuery;
use novarocks_query::{
    admitted_query_context::QueryResultCapacityBinding,
    api::{
        AcceptedExecution, AttemptPreparationError, AttemptPreparationFailure,
        AttemptPreparationPort, AttemptPreparationWork, BackendInstalledAttemptPort, InstalledRun,
        InternalComputationConsumer, InternalConsumerFuture, LogicalBackendOpenError,
        LogicalBackendOpenFailure, LogicalBackendOpenRequest, LogicalBackendSession,
        LogicalExecutionBackendPort, LogicalExit, LogicalInstallRefusal, LogicalRuntimeComposition,
        LogicalRuntimeInstall, QueryExecutionClient, QueryExecutionError, QueryExecutionErrorKind,
        QueryExecutionFuture, QueryExecutionKind, QueryExecutionRequest,
        StatementBackendHealthFailure,
    },
    coordination::{
        LogicalExecutionRowsConfig, LogicalExecutionSupervisor, LogicalExecutionSupervisorConfig,
        executor::LogicalExecutors,
    },
    cpu::DispatchExecutorOwner,
    execution_error::{ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason},
    preparation::{
        CompletedPhysicalPlanCandidate, ExecutionResourceRequirements, FrozenCostEstimate,
        FrozenEstimateUnknownReason, FrozenExecutionDescription, OutputContract,
    },
};
use novarocks_query_admission::{AdmissionConfig, CancellationReason};
use novarocks_result_types::FrozenRootOutput;
use novarocks_sql::compiler::SqlCompileControl;
use std::{
    num::NonZeroUsize,
    sync::{Arc, Mutex, Weak},
    task::{Context, Poll},
    time::{Duration, Instant},
};
use tokio::{sync::Notify, task::JoinHandle};

const WAIT: Duration = Duration::from_secs(5);

/// The process table of one test. No execution here gets a writer.
#[derive(Default)]
struct Executions(Mutex<Table>);
#[derive(Default)]
struct Table {
    closed: bool,
    cancels: Vec<StatementContext>,
    tasks: Vec<JoinHandle<LogicalExit>>,
}
impl Executions {
    fn stop(&self) {
        let cancels = {
            let mut table = self.0.lock().unwrap();
            table.closed = true;
            std::mem::take(&mut table.cancels)
        };
        for cancel in cancels {
            let _ = cancel.cancel(CancellationReason::ServerShutdown);
        }
    }
    async fn join(&self) {
        let tasks = std::mem::take(&mut self.0.lock().unwrap().tasks);
        for task in tasks {
            tokio::time::timeout(WAIT, task).await.unwrap().unwrap();
        }
    }
}
impl LogicalRuntimeInstall for Executions {
    fn accept(
        &self,
        _: QueryExecutionId,
        accepted: AcceptedExecution,
    ) -> Result<(), LogicalInstallRefusal> {
        let mut table = self.0.lock().unwrap();
        if table.closed {
            return Err(LogicalInstallRefusal::RuntimeClosed);
        }
        table.cancels.push(accepted.cancel);
        #[expect(
            clippy::disallowed_methods,
            reason = "This fixture joins every task it accepts."
        )]
        let task = tokio::spawn(accepted.task);
        table.tasks.push(task);
        Ok(())
    }
    fn install(
        &self,
        _: LogicalStart,
        _: LogicalExecutionSupervisorConfig,
        _: LogicalExecutors,
    ) -> Result<InstalledRun, LogicalInstallRefusal> {
        unreachable!("placement never succeeds here")
    }
}
impl BackendInstalledAttemptPort for Executions {
    fn resources_exited(
        &self,
        _: AttemptActivationIdentity,
    ) -> LogicalFuture<'_, Result<(), StatementBackendHealthFailure>> {
        unreachable!("placement never succeeds here")
    }
}

#[derive(Debug, Default)]
struct Backend {
    refuse: bool,
    opened: Mutex<Vec<QueryExecutionId>>,
}
impl LogicalExecutionBackendPort for Backend {
    fn bind_in(
        &self,
        source: &mut Option<LogicalBackendOpenRequest>,
        target: &mut Option<LogicalBackendSession>,
    ) -> Result<(), LogicalBackendOpenError> {
        self.opened
            .lock()
            .unwrap()
            .push(source.as_ref().unwrap().initial_execution());
        if self.refuse {
            return Err(LogicalBackendOpenFailure::rejected("the test backend refuses").into());
        }
        LogicalBackendOpenRequest::bind_in(source, target).map_err(Into::into)
    }
}

fn failed(reason: QueryFailureReason) -> AttemptPreparationError {
    AttemptPreparationFailure::from_input(ExecutionFailureInput::new(
        reason.failure_fact(),
        novarocks_execution_types::SafeDetail::truncating("the test placement ended"),
        ExecutionFailureSite::Coordinator,
    ))
    .into()
}

/// Holds the placement thread until its execution is cancelled.
#[derive(Debug)]
struct Held {
    entered: Arc<Notify>,
    _material: Arc<()>,
}
impl Held {
    fn new() -> (Self, Arc<Notify>, Weak<()>) {
        let entered = Arc::new(Notify::new());
        let material = Arc::new(());
        let released = Arc::downgrade(&material);
        (
            Self {
                entered: entered.clone(),
                _material: material,
            },
            entered,
            released,
        )
    }
}
impl AttemptPreparationPort for Held {
    fn prepare_in(
        &mut self,
        work: &mut AttemptPreparationWork,
    ) -> Result<(), AttemptPreparationError> {
        self.entered.notify_one();
        while work.cancellation().reason().is_none() {
            std::thread::sleep(Duration::from_millis(1));
        }
        Err(failed(QueryFailureReason::Cancelled))
    }
}

struct CaptureCapacity(
    Arc<Mutex<Option<Box<dyn novarocks_coordination::delivery::ResultCapacity>>>>,
);
impl std::fmt::Debug for CaptureCapacity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CaptureCapacity")
    }
}
impl AttemptPreparationPort for CaptureCapacity {
    fn prepare_in(
        &mut self,
        work: &mut AttemptPreparationWork,
    ) -> Result<(), AttemptPreparationError> {
        *self.0.lock().unwrap() = work.result_capacity().map(|capacity| capacity.retain());
        Err(failed(QueryFailureReason::PreparationFailed))
    }
}

#[derive(Debug)]
struct Unreachable;
impl AttemptPreparationPort for Unreachable {
    fn prepare_in(
        &mut self,
        _: &mut AttemptPreparationWork,
    ) -> Result<(), AttemptPreparationError> {
        panic!("this start must not reach placement")
    }
}

/// `internal` counts rows for a consumer inside the coordinator.
fn description(internal: bool) -> FrozenExecutionDescription {
    let id = FragmentId::new(1);
    let mut fragment = FragmentBuilder::new(id);
    let node = fragment.reserve_node_id().unwrap();
    fragment
        .add_values(node, Box::default(), Box::default())
        .unwrap();
    let sink = if internal {
        FragmentSink::Result
    } else {
        FragmentSink::Noop
    };
    let dop = PipelineDopDomain {
        min: 1,
        max: 1,
        requires_power_of_two: true,
    };
    let fragment = fragment
        .finish_definition(node, sink, dop, StagePlacementPolicy::Singleton)
        .unwrap();
    let mut plan = PlanBuilder::new(PlanVersionId::try_new([9; 16]).unwrap());
    plan.add_fragment(fragment).unwrap();
    if internal {
        plan.set_result_port(ResultPort {
            fragment: id,
            output: OutputPort {
                node,
                columns: Box::default(),
            },
            fields: Box::default(),
        })
        .unwrap();
    }
    let candidate = CompletedPhysicalPlanCandidate::for_program(
        plan.finish().unwrap(),
        &SqlCompileControl::unbounded(),
    )
    .unwrap();
    let (kind, candidate, output) = if internal {
        let kind = QueryExecutionKind::Statistics;
        let candidate = candidate
            .freeze_root_output(FrozenRootOutput::CountOnly)
            .unwrap();
        let output = OutputContract::from_completed_candidate(kind, &candidate).unwrap();
        (kind, candidate, output)
    } else {
        (
            QueryExecutionKind::Maintenance,
            candidate,
            OutputContract::CompletionOnly,
        )
    };
    let description = FrozenExecutionDescription::for_completed_plan(
        kind,
        candidate,
        Vec::new(),
        output,
        ExecutionEffect::None,
        Vec::new(),
        FrozenCostEstimate::unknown(FrozenEstimateUnknownReason::NotProjected),
        ExecutionResourceRequirements::unknown(FrozenEstimateUnknownReason::NotProjected),
    )
    .unwrap();
    if internal {
        description.into_internal_computation().unwrap()
    } else {
        description
    }
}

struct Service {
    control: StatementService,
    _dispatcher: DispatchExecutorOwner,
    supervisor: LogicalExecutionSupervisor,
    client: QueryExecutionClient,
    executions: Arc<Executions>,
    backend: Arc<Backend>,
}
impl Service {
    fn new(namespace: u64) -> Self {
        Self::with_backend(namespace, Backend::default())
    }
    fn with_backend(namespace: u64, backend: Backend) -> Self {
        let control =
            StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();
        let dispatcher = DispatchExecutorOwner::new();
        let backend = Arc::new(backend);
        let (supervisor, client) = LogicalExecutionSupervisor::new(
            NonZeroUsize::new(7).unwrap(),
            tokio::runtime::Handle::current(),
            dispatcher.executor(),
            backend.clone(),
            QueryProcessNamespace::new(namespace),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            LogicalExecutionSupervisorConfig::new(
                WAIT,
                OperationWaitCaps::DEFAULT,
                std::time::Duration::from_secs(3),
                LogicalExecutionRowsConfig::new(NonZeroUsize::new(2).unwrap()),
            ),
        );
        control.admission.open();
        Self {
            control,
            _dispatcher: dispatcher,
            supervisor,
            client,
            executions: Arc::new(Executions::default()),
            backend,
        }
    }
    fn root(&self) -> AdmittedQuery {
        self.control.test_query()
    }
    fn request(&self, port: impl AttemptPreparationPort) -> QueryExecutionRequest {
        self.bind(description(false), port)
    }
    fn bind(
        &self,
        description: FrozenExecutionDescription,
        port: impl AttemptPreparationPort,
    ) -> QueryExecutionRequest {
        QueryExecutionRequest::bind(description, port).with_logical_runtime(
            LogicalRuntimeComposition::new(self.executions.clone(), self.executions.clone(), None),
        )
    }
    fn opened(&self) -> Vec<QueryExecutionId> {
        self.backend.opened.lock().unwrap().clone()
    }
    /// Every accepted task has ended and no work is left behind.
    async fn finish(mut self) {
        self.executions.join().await;
        self.supervisor
            .shutdown_until(Instant::now() + WAIT)
            .await
            .unwrap();

        drop(self.client);
        drop(self.supervisor);
        self.control.admission.close();
        self.control.assert_idle();
    }
}

async fn refused(start: QueryExecutionFuture) -> QueryExecutionError {
    match tokio::time::timeout(WAIT, start).await.unwrap() {
        Ok(_) => panic!("this start has no writer"),
        Err(error) => error,
    }
}

async fn released(material: &Weak<()>) {
    tokio::time::timeout(WAIT, async {
        while material.strong_count() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the returned job released its materials");
}

#[tokio::test]
async fn cancellation_answers_an_accepted_start_before_its_placement_returns() {
    let service = Service::new(0x60);
    let root = service.root();
    let scope = root.statement.clone();
    let requester = root.statement.clone();
    let (port, entered, material) = Held::new();
    let start = service.client.start(service.request(port), root.statement);
    tokio::time::timeout(WAIT, entered.notified())
        .await
        .unwrap();
    assert_ne!(service.control.admission.snapshot().admitted_queries, 0);
    requester.cancel(CancellationReason::DeadlineExceeded);
    let error = refused(start).await;
    assert_eq!(error.kind(), QueryExecutionErrorKind::DeadlineExceeded);

    scope.settle();
    released(&material).await;
    service.finish().await;
}

#[tokio::test]
async fn a_deadline_stops_an_execution_without_a_writer() {
    let service = Service::new(0x61);
    let scope = service
        .control
        .statement(Some((Instant::now() + Duration::from_millis(25)).into()));
    scope
        .submit(
            novarocks_query_admission::StatementScheduling::for_default_group(),
            None,
            novarocks_query::statement_usage::StatementUsageWriter::new().reader(),
        )
        .unwrap()
        .await
        .unwrap();
    let root = novarocks_query::test_support::AdmittedQuery {
        statement: scope.clone(),
    };
    let (port, entered, material) = Held::new();
    let start = service.client.start(service.request(port), root.statement);
    tokio::time::timeout(WAIT, entered.notified())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    service.control.expire_deadlines();
    let error = refused(start).await;
    assert_eq!(error.kind(), QueryExecutionErrorKind::DeadlineExceeded);
    let input = error.execution_failure().unwrap();
    assert_eq!(
        input.fact(),
        QueryFailureReason::DeadlineExceeded.failure_fact()
    );
    assert_eq!(input.site(), ExecutionFailureSite::Coordinator);
    assert_eq!(
        scope.cancellation().reason(),
        Some(CancellationReason::DeadlineExceeded)
    );

    scope.settle();
    released(&material).await;
    service.finish().await;
}

#[tokio::test]
async fn admitted_capacity_reaches_placement_and_survives_a_failed_start() {
    let service = Service::new(0x62);
    let root = service.root();
    let scope = root.statement.clone();
    let capacity = service.control.results.clone();
    let window = scope.results().internal();
    let original = QueryResultCapacityBinding::try_new(&scope, window.retain_alias()).unwrap();
    let activity = original.begin_result_activity().unwrap();
    let captured = Arc::new(Mutex::new(None));
    let request = service
        .request(CaptureCapacity(captured.clone()))
        .with_result_capacity(original.clone())
        .unwrap();
    refused(service.client.start(request, root.statement)).await;
    let observed = captured.lock().unwrap().take().unwrap();
    assert!(
        observed
            .window_alias()
            .shares_capacity_with(&original.window_alias())
    );
    assert!(observed.window_alias().belongs_to(scope.results()));
    // An activity of the original binding stays visible through the one the
    // placement saw.
    let mut exited = observed.result_activities_exited();
    assert!(futures::poll!(&mut exited).is_pending());
    drop(activity);
    exited.await;
    drop((original, window));
    assert_eq!(capacity.snapshot().held_positions[2], 1);
    drop(observed);
    assert_eq!(capacity.snapshot().held_positions[2], 0);

    scope.settle();
    service.finish().await;
}

#[tokio::test]
async fn foreign_runtime_capacity_is_rejected_before_the_backend_opens() {
    let service = Service::new(0x63);
    let foreign = Service::new(0x64);
    let root = service.root();
    let foreign_root = foreign.root();
    let scope = root.statement.clone();
    let foreign_scope = foreign_root.statement.clone();
    assert_eq!(
        scope.id(),
        foreign_scope.id(),
        "runtime identity must also be checked"
    );
    let capacity = foreign_scope.observation().results;
    let window = foreign_scope.results().internal();
    let original =
        QueryResultCapacityBinding::try_new(&foreign_scope, window.retain_alias()).unwrap();
    let request = service
        .request(Unreachable)
        .with_result_capacity(original.clone())
        .unwrap();
    let error = refused(service.client.start(request, root.statement)).await;
    assert_eq!(error.kind(), QueryExecutionErrorKind::InvalidRequest);
    assert!(service.opened().is_empty());
    service.executions.join().await;
    assert_eq!(capacity.snapshot().held_positions[2], 1);
    drop((original, window));
    assert_eq!(capacity.snapshot().held_positions[2], 0);

    foreign_root.statement.settle();

    scope.settle();
    foreign_scope.settle();
    service.finish().await;
    foreign.finish().await;
}

#[tokio::test]
async fn a_reserved_identity_reaches_the_backend_unchanged() {
    let service = Service::with_backend(
        0x65,
        Backend {
            refuse: true,
            ..Backend::default()
        },
    );
    let root = service.root();
    let scope = root.statement.clone();
    let reserved = service.client.reserve_identity().unwrap();
    let expected = reserved.execution();
    let start =
        service
            .client
            .start_reserved(service.request(Unreachable), root.statement, reserved);
    assert_eq!(
        refused(start).await.kind(),
        QueryExecutionErrorKind::Rejected
    );
    assert_eq!(service.opened(), [expected]);

    scope.settle();
    service.finish().await;
}

#[tokio::test]
async fn a_foreign_reservation_is_refused_before_backend_side_effects() {
    let service = Service::new(0x66);
    let donor = Service::new(0x66);
    let reserved = donor.client.reserve_identity().unwrap();
    let root = service.root();
    let scope = root.statement.clone();
    let start =
        service
            .client
            .start_reserved(service.request(Unreachable), root.statement, reserved);
    assert_eq!(
        refused(start).await.kind(),
        QueryExecutionErrorKind::InvalidRequest
    );
    assert!(service.opened().is_empty());

    scope.settle();
    service.finish().await;
    donor.finish().await;
}

#[derive(Debug)]
struct NeverConsumes;
impl InternalComputationConsumer for NeverConsumes {
    fn begin_local_close(&self) {}
    fn poll_local_closed(
        &self,
        _: &mut Context<'_>,
    ) -> Poll<Result<(), StatementBackendHealthFailure>> {
        Poll::Ready(Ok(()))
    }
    fn consume(&self, _: InternalConsumerActivation) -> InternalConsumerFuture {
        panic!("a refused start must not activate its consumer")
    }
}

#[tokio::test]
async fn a_mismatched_internal_registration_is_refused_before_the_backend_opens() {
    let service = Service::new(0x67);
    let wrong_boundary = service
        .request(Unreachable)
        .with_internal_consumer(Arc::new(NeverConsumes));
    assert!(
        matches!(wrong_boundary, Err(ref error) if error.kind() == QueryExecutionErrorKind::InvalidRequest)
    );
    let root = service.root();
    let scope = root.statement.clone();
    let missing = service.bind(description(true), Unreachable);
    let error = refused(service.client.start(missing, root.statement)).await;
    assert_eq!(error.kind(), QueryExecutionErrorKind::InvalidRequest);
    assert!(service.opened().is_empty());

    scope.settle();
    service.finish().await;
}

#[tokio::test]
async fn stopping_acceptance_cancels_accepted_starts_and_returns_new_ones_unchanged() {
    let service = Service::new(0x68);
    let mut accepted = Vec::new();
    for _ in 0..2 {
        let root = service.root();
        let scope = root.statement.clone();
        let (port, entered, material) = Held::new();
        let start = service.client.start(service.request(port), root.statement);
        tokio::time::timeout(WAIT, entered.notified())
            .await
            .expect("one held placement does not delay the other");
        accepted.push((start, scope, material));
    }
    let late = service.root();
    let late_scope = late.statement.clone();
    service.executions.stop();
    for (start, scope, material) in accepted {
        assert_eq!(
            refused(start).await.kind(),
            QueryExecutionErrorKind::Cancelled
        );

        scope.settle();
        released(&material).await;
    }

    let (port, _entered, material) = Held::new();
    let mut input = Some(
        service
            .client
            .prepare_observed_start(service.request(port), None)
            .unwrap_or_else(|(error, _, _)| panic!("start input: {error}")),
    );
    let mut owner = Some(late.statement);
    let (mut ready, mut exit) = (None, None);
    let error = service
        .client
        .start_observed_in(&mut input, &mut owner, &mut ready, &mut exit)
        .expect_err("a stopped table accepts nothing");
    assert_eq!(error.kind(), QueryExecutionErrorKind::Rejected);
    assert!(input.is_some() && owner.is_some() && ready.is_none() && exit.is_none());
    assert_eq!(material.strong_count(), 1);
    assert_eq!(late_scope.cancellation().reason(), None);

    // The one-step entry settles the refused work itself, also when that
    // work was cancelled first.
    let owner = owner.take().unwrap();
    owner.cancel(CancellationReason::Requested);
    drop(owner);
    drop(input);

    late_scope.settle();
    for cancelled in [false, true] {
        let root = service.root();
        let scope = root.statement.clone();
        let cancellation = scope.cancellation();
        if cancelled {
            root.statement
                .clone()
                .cancel(CancellationReason::DeadlineExceeded);
        }
        let error = refused(
            service
                .client
                .start(service.request(Unreachable), root.statement),
        )
        .await;
        assert_eq!(error.kind(), QueryExecutionErrorKind::Rejected);
        assert_eq!(
            cancellation.reason(),
            cancelled.then_some(CancellationReason::DeadlineExceeded)
        );

        scope.settle();
    }
    service.finish().await;
}
