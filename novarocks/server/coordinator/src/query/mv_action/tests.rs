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

//! The command queue, issuance before installation, and retirement after a
//! late preparation reply are private. Use the normal MV phase and QA start.
use super::*;
use crate::mv::domain::application::MvRefreshRequestMode;
use crate::query_execution::{
    completion::PreparedLogicalRead,
    internal_result_cpu::InternalResultCpuOwner,
    logical_execution::{
        InitialComputationReservation, OriginalComputationStart, PreparedLogicalComputation,
    },
    physical_encoding::original_mv_assembly,
    write_session::tests as writes,
};
use crate::rpc::{data_runtime::CoordinatorDataRuntime, task_transport::tests::Loopback};
use crate::task_execution::blocking_io::ConnectorBlockingIoSupervisor;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_failure_types::{FailureProjection, ResourceDimension, ResourceFacts, ResourceScope};
use novarocks_query::{
    api::{
        AttemptPreparationFailure, AttemptPreparationFuture, AttemptPreparationPort,
        AttemptPreparationWork, QueryExecutionClient, QueryExecutionError,
        ReservedExecutionIdentity,
    },
    execution_error::{ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason},
};
use novarocks_workload_control::{WorkClass, WorkOwner, WorkRequest};
use std::{
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    task::Waker,
    time::{Duration, Instant},
};

#[derive(Debug, Default)]
struct Gate {
    entered: AtomicBool,
    release: tokio::sync::Notify,
    replied: AtomicBool,
}
#[derive(Debug)]
struct Preparation(Arc<Gate>);
impl AttemptPreparationPort for Preparation {
    fn prepare_in<'a>(
        &'a mut self,
        _: &'a mut AttemptPreparationWork,
    ) -> AttemptPreparationFuture<'a> {
        Box::pin(async move {
            self.0.entered.store(true, Ordering::SeqCst);
            self.0.release.notified().await;
            self.0.replied.store(true, Ordering::SeqCst);
            Err(
                AttemptPreparationFailure::from_input(ExecutionFailureInput::new(
                    QueryFailureReason::PreparationFailed.failure_fact(),
                    novarocks_execution_types::SafeDetail::truncating("late preparation failure"),
                    ExecutionFailureSite::Coordinator,
                ))
                .into(),
            )
        })
    }
}

struct Launch {
    client: QueryExecutionClient,
    identities: AtomicUsize,
    starts: AtomicUsize,
    gate: Arc<Gate>,
}
impl LogicalExecutionLauncher for Launch {
    fn reserve_identity(&self) -> Result<ReservedExecutionIdentity, QueryExecutionError> {
        self.identities.fetch_add(1, Ordering::SeqCst);
        self.client.reserve_identity()
    }
    fn resolve_statement_observation(
        &self,
        _: &novarocks_dev_controls::target_binding::StatementWorkNomination,
    ) -> Option<crate::preparation_diagnostics::StatementObservationHandle> {
        None
    }
    fn start_read_in(
        &self,
        _: &mut Option<PreparedLogicalRead>,
        _: &mut Option<WorkOwner>,
        _: &novarocks_query::admitted_query_context::QueryResultCapacityBinding,
        _: &Arc<crate::query::read_action::io_source::ReadMetadataIoSource>,
        _: &mut OriginalComputationStart,
        _: Option<crate::preparation_diagnostics::StatementObservationHandle>,
    ) -> Result<novarocks_query::api::LogicalExecutionStartAttempt, QueryExecutionError> {
        unreachable!()
    }
    fn start_computation_in(
        &self,
        computation: &mut Option<PreparedLogicalComputation>,
        owner: &mut Option<WorkOwner>,
        capacity: &novarocks_query::admitted_query_context::QueryResultCapacityBinding,
        _: &Arc<MetadataIoAdmission>,
        original: &mut OriginalComputationStart,
        _: Option<crate::preparation_diagnostics::StatementObservationHandle>,
    ) -> Result<novarocks_query::api::LogicalExecutionStartAttempt, QueryExecutionError> {
        self.starts.fetch_add(1, Ordering::SeqCst);
        let request = computation
            .take()
            .unwrap()
            .bind_for_preparation_test(Preparation(self.gate.clone()), capacity)?;
        original.input = Some(
            self.client
                .prepare_observed_start(request, original.reservation.take())
                .map_err(|(error, _, _)| error)?,
        );
        self.client.start_observed_in(
            &mut original.input,
            owner,
            &mut original.ready,
            &mut original.exit,
        )
    }
}

fn request() -> StepRequest {
    StepRequest::Iceberg {
        target: SqlMvTarget {
            catalog: Some("ice".into()),
            database: "sales".into(),
            name: "mv".into(),
        },
        statement: MvRefreshRequest {
            name_parts: vec!["ice".into(), "sales".into(), "mv".into()],
            mode: MvRefreshRequestMode::IncrementalAllowed,
        },
        repartition: None,
    }
}
fn command<S>() -> CommandSteps<S> {
    let context = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(180),
        novarocks_resource_api::stop::StopSource::new().view(),
        novarocks_connector_types::MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES,
        novarocks_connector_types::MAX_CONNECTOR_TOTAL_PAYLOAD_BYTES,
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap();
    let mut command = CommandSteps::new(context);
    command.steps.push_back(request());
    command
}

#[test]
fn waiting_resumes_the_same_preparation_and_completes_once() {
    let mut command = command();
    assert!(
        command
            .poll_step(
                |_, _| Ok(0),
                |polls| {
                    *polls += 1;
                    Poll::Pending
                }
            )
            .is_pending()
    );
    assert!(
        command
            .poll_step(
                |_, _| panic!("duplicate preparation"),
                |polls| {
                    *polls += 1;
                    Poll::Ready(Ok(()))
                }
            )
            .is_ready()
    );
    assert!(
        command
            .poll_step(|_, _| unreachable!(), |_| unreachable!())
            .is_ready()
    );
    assert!(matches!(command.selected, Some(Ok(()))));
    assert_eq!(command.retired, [2]);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shortage {
    ClusterMemory(novarocks_failure_types::ClusterMemoryFailure),
    Capacity,
    ProcessLimit,
    ConnectorUnavailable,
}
struct Refresh {
    phase: Option<rpc::MvPhase>,
}
impl Refresh {
    fn new(request: StepRequest) -> Self {
        let StepRequest::Iceberg {
            statement,
            repartition: None,
            ..
        } = request
        else {
            panic!("expected incremental refresh")
        };
        assert!(!statement.is_full());
        Self { phase: None }
    }
}

fn shortage(case: Shortage) -> QueryServiceError {
    match case {
        Shortage::ClusterMemory(reason) => {
            let state =
                super::step::published_state_for_test(true).expect("original T was applied");
            assert_eq!(
                state,
                novarocks_query::api::StatementExternalEffectDisposition::KnownCommitted
            );
            assert_eq!(super::step::published_state_for_test(false), None);
            let error = QueryServiceError::from_execution_failure(
                ExecutionFailureInput::cluster_memory(reason),
            )
            .attach_external_effect_disposition(state);
            assert_eq!(
                super::classify_refresh_execution_failure(&error),
                novarocks_mv::refresh_failure::MvRefreshFailureClass::RecoveryUnavailable
            );
            error
        }
        Shortage::Capacity => original_error(WorkError::Capacity("original MV phase")),
        Shortage::ConnectorUnavailable => original_error(ConnectorError::new(
            ConnectorErrorKind::Unavailable,
            "original refresh connector unavailable",
        )),
        Shortage::ProcessLimit => {
            let fact = WorkError::Capacity("process memory")
                .failure_fact()
                .with_resource(ResourceFacts {
                    request_scope: Some(ResourceScope::Query),
                    constraint_scope: Some(ResourceScope::Process),
                    dimension: ResourceDimension::Bytes,
                    requested: Some(99),
                    required_growth: Some(9),
                    limit: Some(90),
                    live: Some(81),
                    committed: Some(3),
                });
            QueryServiceError::from_execution_failure(ExecutionFailureInput::new(
                fact,
                novarocks_execution_types::SafeDetail::truncating("process resource limit"),
                ExecutionFailureSite::Coordinator,
            ))
        }
    }
}

async fn run(case: Shortage) {
    let handle = tokio::runtime::Handle::current();
    let mut cpu = InternalResultCpuOwner::try_new_for_test().unwrap();
    let mut runtime = (
        ConnectorBlockingIoSupervisor::new(handle.clone()),
        CoordinatorDataRuntime::new(handle),
    );
    runtime
        .0
        .install_connector_creator_cpu(cpu.runtime())
        .unwrap();
    let mut peer = Loopback::start().await;
    let mut process = crate::fixtures::recipe::prepare_original_recipe_process_with_budgets(
        &runtime.1,
        peer.descriptor(novarocks_cluster_types::testkit::worker_process_id()),
        novarocks_control_runtime::history::HistoryCapture::new(65_536),
        Some(&mut cpu),
        Duration::from_secs(1),
        Duration::from_secs(5),
    );
    let launcher = Arc::new(Launch {
        client: process.client.clone(),
        identities: AtomicUsize::new(0),
        starts: AtomicUsize::new(0),
        gate: Arc::default(),
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(180);
    let root = process
        .workload
        .try_begin_root(WorkRequest {
            class: WorkClass::Query,
            deadline: Some(deadline),
        })
        .unwrap();
    let io = MetadataIoAdmission::for_original_source(&root.owner, Vec::new()).unwrap();
    let scope = root.owner.scope();
    let cancellation = scope.cancellation().unwrap();
    let mut slot = Some(root.owner);
    let mut cx = Context::from_waker(Waker::noop());
    let expected = shortage(case);
    let writes = writes::fixture_with_outcome(1, 16, writes::known_committed());
    let mut sequence = command();
    assert_eq!(
        classify_refresh_execution_failure(&expected),
        if matches!(case, Shortage::ClusterMemory(_)) {
            novarocks_mv::refresh_failure::MvRefreshFailureClass::RecoveryUnavailable
        } else {
            novarocks_mv::refresh_failure::MvRefreshFailureClass::TemporaryShortage
        }
    );
    let mut created = 0;
    let watchdog = Instant::now() + Duration::from_secs(15);
    loop {
        assert!(
            Instant::now() < watchdog,
            "original phase did not reach {case:?}"
        );
        if io.poll_progress(slot.as_ref().unwrap(), &mut cx).unwrap() {
            let mut owner =
                GovernedActionContext::new(&scope, &mut slot, &cancellation, None, None);
            let result = sequence.poll_step(
                |request, _| {
                    created += 1;
                    Ok(Refresh::new(request))
                },
                |refresh| {
                    if case != Shortage::ConnectorUnavailable {
                        let phase = refresh.phase.get_or_insert_with(|| {
                            let initial = InitialComputationReservation::new(
                                launcher.reserve_identity().unwrap(),
                            )
                            .unwrap();
                            rpc::MvPhase::new(
                                scope.clone(),
                                initial,
                                launcher.clone(),
                                original_mv_assembly(writes.session.clone()),
                                None,
                            )
                        });
                        let ready = phase.poll_ready(&runtime, &io, &mut owner, &mut cx);
                        assert!(
                            ready.is_pending(),
                            "unexpected Ready before failure: {ready:?}"
                        );
                        if !launcher.gate.entered.load(Ordering::SeqCst) {
                            return Poll::Pending;
                        }
                        assert!(phase.assembly_installed());
                    } else {
                        assert!(refresh.phase.is_none());
                    }
                    assert!(deadline > tokio::time::Instant::now() + Duration::from_secs(60));
                    if let Shortage::ClusterMemory(reason) = case {
                        let error = novarocks_query::session_outcome::governed_cancellation_error(
                            novarocks_workload_control::CancellationReason::ClusterMemory(reason),
                        )
                        .attach_external_effect_disposition(
                            expected.external_effect_disposition().unwrap(),
                        );
                        return Poll::Ready(Err(error.into()));
                    }
                    Poll::Ready(Err(expected.clone().into()))
                },
            );
            if result.is_ready() {
                break;
            }
        }
        process
            .fixture
            .progress(
                crate::fixtures::ProgressSelection::All,
                crate::fixtures::ProgressBudget::default(),
            )
            .await;
        tokio::task::yield_now().await;
    }
    let issued = usize::from(case != Shortage::ConnectorUnavailable);
    assert_eq!(
        sequence
            .selected
            .as_ref()
            .unwrap()
            .as_ref()
            .unwrap_err()
            .service,
        expected
    );
    assert_eq!(launcher.identities.load(Ordering::SeqCst), issued);
    assert_eq!(launcher.starts.load(Ordering::SeqCst), issued);
    assert_eq!(sequence.retired.len(), 1);
    assert!(sequence.active.is_none() && sequence.steps.is_empty());
    if let Some(phase) = &mut sequence.retired[0].phase {
        assert!(phase.poll_closed(&mut cx).is_pending());
        launcher.gate.release.notify_one();
        loop {
            assert!(Instant::now() < watchdog, "original phase did not exit");
            io.poll_actual_progress_continuing(&mut cx).unwrap();
            if let Poll::Ready(result) = phase.poll_closed(&mut cx) {
                result.unwrap();
                break;
            }
            process
                .fixture
                .progress(
                    crate::fixtures::ProgressSelection::All,
                    crate::fixtures::ProgressBudget::default(),
                )
                .await;
            tokio::task::yield_now().await;
        }
        assert!(launcher.gate.replied.load(Ordering::SeqCst));
    }
    // The connector session was opened before the failure. Abort it once
    // after the original work exits and check that no finish ever ran.
    writes
        .session
        .abort_for_test(writes::request_context())
        .unwrap();
    tokio::time::advance(Duration::from_secs(61)).await;
    assert!(
        sequence
            .poll_step(
                |_, _| panic!("failed step was recreated"),
                |_| panic!("retired step was polled for business")
            )
            .is_ready()
    );
    assert_eq!(
        sequence
            .selected
            .as_ref()
            .unwrap()
            .as_ref()
            .unwrap_err()
            .service,
        expected
    );
    assert_eq!(created, 1);
    assert_eq!(launcher.identities.load(Ordering::SeqCst), issued);
    assert_eq!(launcher.starts.load(Ordering::SeqCst), issued);
    assert_eq!(sequence.retired.len(), 1);
    let counts = {
        let record = writes.recorded.lock().unwrap();
        (
            record.begin,
            record.finish,
            record.abort,
            record.reconcile,
            record.publication.is_some(),
        )
    };
    assert_eq!(counts, (1, 0, 1, 0, false));
    // Resuming keeps the virtual offset. Supply absolute deadlines in the
    // clock used by timeout_at, including the elapsed backoff interval.
    tokio::time::resume();
    let shutdown_deadline = || (tokio::time::Instant::now() + Duration::from_secs(5)).into_std();
    drop(sequence);
    drop(writes);
    drop(launcher);
    loop {
        assert!(
            Instant::now() < watchdog,
            "original metadata did not quiesce"
        );
        if let Poll::Ready(result) = io.poll_quiescent(slot.as_ref().unwrap(), &mut cx) {
            result.unwrap();
            break;
        }
        tokio::task::yield_now().await;
    }
    drop(io);
    process
        .supervisor
        .shutdown_until(shutdown_deadline())
        .await
        .unwrap();
    process
        .process
        .close_original_host_registration_for_fixture();
    process.fixture.finish().await;
    drop(cancellation);
    slot.take().unwrap().complete();
    root.business.release();
    tokio::time::timeout(Duration::from_secs(5), scope.wait_released())
        .await
        .unwrap();
    drop(scope);
    process.workload.close_admission();
    let shutdown = shutdown_deadline();
    runtime
        .1
        .drain_original_apply_until(shutdown)
        .await
        .unwrap();
    runtime.1.drain_rpc_outgoing_until(shutdown).await.unwrap();
    assert!(peer.settle().await);
    assert!(process.process.original_registries_empty_for_fixture());
    runtime.0.shutdown_until(shutdown).await.unwrap();
    cpu.shutdown_until(shutdown).await.unwrap();
    process
        .workload
        .shutdown()
        .map_err(|failure| failure.error())
        .unwrap();
}
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn capacity_after_launch_does_not_restart_the_step() {
    run(Shortage::Capacity).await;
}
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn process_limit_after_launch_does_not_restart_the_step() {
    run(Shortage::ProcessLimit).await;
}
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn unavailable_before_assembly_does_not_restart_the_step() {
    run(Shortage::ConnectorUnavailable).await;
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn cluster_memory_after_launch_preserves_committed_effect_without_restarting() {
    use novarocks_failure_types::ClusterMemoryFailure::*;
    for (index, reason) in [Pressure, UserLimit(123), TotalLimit(34)]
        .into_iter()
        .enumerate()
    {
        if index != 0 {
            tokio::time::pause();
        }
        run(Shortage::ClusterMemory(reason)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restricted_refresh_checks_the_caller_before_refusing_computation() {
    use crate::query::trino_statement::tests::{execute, request};
    use novarocks_access_control::{AccessError, CatalogAction};
    use novarocks_access_control_testkit::{Call, TestPolicy};
    use novarocks_query::session::QuerySession;
    let policy = Arc::new(TestPolicy::default());
    let host = Arc::new(
        novarocks_catalog::ConnectorControlHost::new()
            .with_system_policies(vec![policy.clone()], true)
            .unwrap(),
    );
    crate::server::with_statement_service_and_control(
        novarocks_workload_control::WorkloadConfig {
            query_concurrency_limit: 1,
            waiting_limit: 1,
        },
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        host.clone(),
        async |mut service, workload, _| {
            service.topology = crate::query::tests::ready_statement_topology();
            for denied in [true, false] {
                policy.decide(move |_, call| match call {
                    Call::Catalog(_, CatalogAction::RefreshMaterializedView(_)) if denied => {
                        Err(AccessError::Denied("refresh denied".into()))
                    }
                    _ => Ok(()),
                });
                for sql in [
                    "REFRESH MATERIALIZED VIEW default_catalog.db.mv",
                    "EXPLAIN REFRESH MATERIALIZED VIEW default_catalog.db.mv",
                ] {
                    let session = service
                        .open_coordinator_statement_session(request(&service, &host))
                        .unwrap();
                    let result = execute(&session, sql).await;
                    session.close();
                    workload.wait_until_no_root_responsibilities().await;
                    let error = result.unwrap_err();
                    assert_eq!(workload.snapshot().admitted_queries, 0);
                    if denied {
                        assert_eq!(
                            error.kind(),
                            QueryServiceErrorKind::PermissionDenied,
                            "{sql}: {error:?}"
                        );
                    } else {
                        assert_eq!(
                            error.user_error().unwrap().code().as_str(),
                            "sql.analyze.unsupported_query_shape",
                            "{sql}: {error:?}"
                        );
                        assert!(
                            error
                                .to_string()
                                .contains(crate::mv::domain::iceberg_guard::MV_DATA_UNAVAILABLE),
                            "{sql}: {error:?}"
                        );
                    }
                }
            }
        },
    )
    .await;
}
