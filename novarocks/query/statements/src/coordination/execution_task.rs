// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! The one task that owns a logical execution from acceptance to its end.
//!
//! It places the execution, installs the writer and then runs that writer to
//! completion. Before installation the only failures are local, so they settle
//! this execution alone.
//!
//! Design: ADR-0392 (docs/adr/ADR-0392-wait-for-workers-before-planning-and-own-each-execution-from-acceptance.md).

use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use futures::FutureExt;
use futures::future::BoxFuture;
use novarocks_cluster_types::CoordinatorProcessId;
use novarocks_coordination_types::MonotonicClock;
use novarocks_execution_types::{QueryExecutionId, SafeDetail, failure::FailureProjection};
use novarocks_workload_control::{CancellationReason, Stage, WorkOwner};
use tokio::sync::oneshot;

use super::original_exit::OriginalLogicalExit;
use super::placement::{PlacementMaterials, place};
use super::supervisor::{LogicalExecutionSupervisorConfig, cancellation_error, work_error};
use super::{LogicalExecutionRuntimeRegistryError, LogicalExecutionRuntimeRegistryHandle};
use crate::api::logical_runtime::{InstalledRun, LogicalExit};
use crate::api::{
    AttemptPreparationError, ExecutionOutputObligation, LogicalBackendOpenError,
    LogicalBackendOpenRequest, QueryExecutionError, QueryExecutionErrorKind,
};
use crate::cpu::{DispatchExecutor, ExecutorRunError};
use crate::execution_error::{ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason};
use crate::preparation::OutputContract;
use novarocks_coordination::delivery::ResultSchema;

/// What an accepted execution needs before its writer exists.
pub(super) struct ExecutionStart {
    pub(super) dispatch: DispatchExecutor,
    pub(super) source: Arc<OriginalLogicalExit>,
    pub(super) reply: oneshot::Sender<Result<ExecutionOutputObligation, QueryExecutionError>>,
    pub(super) execution: QueryExecutionId,
    pub(super) coordinator_process_id: CoordinatorProcessId,
    pub(super) config: LogicalExecutionSupervisorConfig,
    pub(super) clock: Arc<dyn MonotonicClock>,
    pub(super) registry: LogicalExecutionRuntimeRegistryHandle,
}

/// How the part before the writer ended.
struct Started {
    failure: Option<QueryExecutionError>,
    run: Option<BoxFuture<'static, LogicalExit>>,
}

/// The caller sends the materials only after this task was accepted. Without
/// them the task owns nothing and ends.
pub(super) async fn run(accepted: oneshot::Receiver<(WorkOwner, ExecutionStart)>) -> LogicalExit {
    let Ok((owner, start)) = accepted.await else {
        return LogicalExit::Completed;
    };
    let source = Arc::clone(&start.source);
    let registry = start.registry.clone();
    let started = AssertUnwindSafe(start_and_close_uninstalled(owner, start))
        .catch_unwind()
        .await;
    let (started, panic) = match started {
        Ok(started) => (started, None),
        Err(payload) => (
            Started {
                failure: Some(QueryExecutionError::from_execution(
                    ExecutionFailureInput::new(
                        QueryFailureReason::LogicalFailureUnspecified.failure_fact(),
                        SafeDetail::truncating("logical execution panicked before installation"),
                        ExecutionFailureSite::Coordinator,
                    ),
                )),
                run: None,
            },
            Some(payload),
        ),
    };
    source.finish_start(&registry, started.failure.clone(), panic);
    drop((source, registry));
    match (started.run, started.failure) {
        (Some(run), _) => run.await,
        (None, Some(error)) => LogicalExit::OwnerFailed(error),
        (None, None) => LogicalExit::Completed,
    }
}

async fn start_and_close_uninstalled(owner: WorkOwner, start: ExecutionStart) -> Started {
    let source = Arc::clone(&start.source);
    let consumer = source
        .backend
        .try_lock()
        .expect("an accepted execution has not used its body")
        .start
        .as_ref()
        .and_then(crate::api::QueryExecutionRequest::original_internal_consumer);
    let mut started = start_execution(owner, start).await;
    if let Some(consumer) = consumer.filter(|_| !source.logical_runtime_installed()) {
        // An installed execution closes this consumer itself.
        consumer.begin_local_close();
        if let Err(original) = std::future::poll_fn(|cx| consumer.poll_local_closed(cx)).await {
            source.retain_local_consumer_failure_silent(original);
            started.failure.get_or_insert_with(|| {
                internal_consumer_panicked("Original Internal local close remains unresolved")
            });
        }
    }
    started
}

async fn start_execution(owner: WorkOwner, start: ExecutionStart) -> Started {
    let ExecutionStart {
        dispatch,
        source,
        reply,
        execution: initial_execution,
        coordinator_process_id,
        config,
        clock,
        registry,
    } = start;
    let mut pending_owner = PendingWorkOwner(Some(owner));
    let requester = pending_owner.owner().cancellation_requester();
    let scope = pending_owner.owner().scope();
    let backend_body = Arc::clone(&source.backend);
    let mut backend_guard = backend_body.clone().lock_owned().await;
    let body = &mut *backend_guard;
    let request = body.start.as_ref().expect("original stable start input");
    if let Err(error) = request.validate_internal_consumer() {
        return fail_uninstalled_start(pending_owner, reply, error);
    }
    if let Err(error) = request.validate_result_capacity(&scope) {
        return fail_uninstalled_start(pending_owner, reply, error);
    }
    if !request.parts_match() {
        return fail_uninstalled_start(
            pending_owner,
            reply,
            QueryExecutionError::new(
                QueryExecutionErrorKind::InvalidRequest,
                "original Backend seed differs from its frozen description",
            ),
        );
    }
    // into_parts only checks the atomically frozen seed/plan identity. Its
    // private constructor already validated that relation; there is no foreign
    // callback between this take and all original stable destination fields.
    let memory_control = request.memory_control.clone();
    let (description, seed, consumer, capacity) = body.start.take().unwrap().into_parts();
    body.description = Some(Arc::new(description));
    body.seed = Some(seed);
    body.consumer = consumer;
    body.capacity = capacity;
    body.streamed_computation = body
        .capacity
        .as_ref()
        .and_then(|capacity| capacity.streamed_computation_producer());
    let description = Arc::clone(body.description.as_ref().unwrap());
    let internal_consumer = body.consumer.clone();
    let internal = internal_consumer.is_some();
    let result_schema = match description.output() {
        OutputContract::Rows(fields) => {
            let mut schema = ResultSchema::new(Arc::clone(fields));
            let plan = description.completed_candidate().plan();
            if let Some(novarocks_physical_plan::FragmentSink::RootResult(root)) = plan
                .result_port()
                .and_then(|port| plan.fragments().get(&port.fragment))
                .map(|fragment| fragment.sink())
                && let novarocks_result_types::FrozenRootOutput::ClientRows(render) = root.output()
            {
                schema = schema.with_client_render(render.clone());
            }
            Some(schema)
        }
        OutputContract::CompletionOnly => None,
    };
    let cancellation = match scope.cancellation() {
        Ok(cancellation) => cancellation,
        Err(error) => return fail_uninstalled_start(pending_owner, reply, work_error(error)),
    };
    let (request, acceptance) = LogicalBackendOpenRequest::issue(
        initial_execution,
        Arc::clone(&description),
        scope.id(),
        cancellation.clone(),
        body.seed.take().unwrap(),
    );
    body.open = Some(request);
    body.acceptance = Some(acceptance);
    source.backend_pre_actor_started_silent();
    let opened = body
        .port
        .as_ref()
        .unwrap()
        .bind_in(&mut body.open, &mut body.session);
    if let Err(error) = opened {
        return fail_uninstalled_start(pending_owner, reply, backend_open_error(error));
    }
    if let Err(error) = body
        .acceptance
        .as_ref()
        .unwrap()
        .validate(body.session.as_ref().unwrap())
    {
        return fail_uninstalled_start(pending_owner, reply, contract_error(error));
    }
    drop(body.acceptance.take());
    body.session
        .as_mut()
        .unwrap()
        .set_result_capacity_in(&mut body.capacity);
    if let Err(error) = body
        .session
        .as_mut()
        .unwrap()
        .begin_preparation(initial_execution)
    {
        return fail_uninstalled_start(pending_owner, reply, contract_error(error));
    }
    let materials = PlacementMaterials::new(std::mem::take(body));
    // A cancelled wait leaves the job behind. It releases the materials on its
    // own thread, and nothing here waits for it.
    let placed = match novarocks_coordination::dispatch::run_dispatch_job(
        &dispatch.governed(crate::cancellation::QueryCancellationView::governed(
            cancellation.clone(),
            None,
        )),
        move || place(materials, coordinator_process_id),
    )
    .await
    {
        Ok(Ok(placed)) => placed,
        Ok(Err(error)) => return fail_uninstalled_start(pending_owner, reply, error),
        Err(ExecutorRunError::Cancelled(_)) => {
            let reason = cancellation.cancelled().await;
            let _ = requester.request(reason.clone());
            return fail_uninstalled_start(
                pending_owner,
                reply,
                pre_install_cancellation_error(reason),
            );
        }
        Err(error) => {
            return fail_uninstalled_start(pending_owner, reply, placement_job_error(error));
        }
    };
    let schedule = placed.schedule;
    *body = placed.materials.into_body();
    if let Some(reason) = cancellation.reason() {
        return fail_uninstalled_start(
            pending_owner,
            reply,
            pre_install_cancellation_error(reason),
        );
    }
    let session = body
        .session
        .as_mut()
        .expect("placement returns its session");
    let stage = match scope.track_stage(Stage::Execution) {
        Ok(stage) => stage,
        Err(error) => return fail_uninstalled_start(pending_owner, reply, work_error(error)),
    };
    let node_executions = schedule.node_executions().to_vec();
    let mut reservation = match registry.reserve_with_original_exit(
        initial_execution,
        node_executions,
        Some(Arc::clone(&source)),
    ) {
        Ok(reservation) => reservation,
        Err(error) => {
            drop(stage);
            return fail_uninstalled_start(pending_owner, reply, registry_error(error));
        }
    };
    let row_carrier = if internal || result_schema.is_some() {
        match description.row_carrier() {
            Ok(carrier) => Some(carrier),
            Err(error) => {
                drop(stage);
                return fail_uninstalled_start(
                    pending_owner,
                    reply,
                    QueryExecutionError::new(QueryExecutionErrorKind::InvalidRequest, error),
                );
            }
        }
    } else {
        None
    };
    use super::executor::{BackendExecutor, CancelObserver, GovernanceExecutor, LogicalExecutors};
    use novarocks_coordination::delivery::{ConsumerExecutor, RelayExecutor};
    use novarocks_coordination_types::AttemptActivationIdentity;
    use novarocks_logical_execution::start::{
        InitialAttempt, LogicalBudgets, LogicalFinishBoundary, LogicalOutputMode,
        LogicalPlanIdentity, LogicalPolicy, LogicalStart, ObservationBudgets, RootCarrier,
    };
    let composition = match session.take_runtime_composition() {
        Ok(original) => original,
        Err(error) => {
            drop(stage);
            return fail_uninstalled_start(pending_owner, reply, error);
        }
    };
    let (installer, attempts, observations) = composition.into_parts();
    let actor = reservation.actor_instance();
    let activation = AttemptActivationIdentity::from_parts(actor.get(), initial_execution, 1);
    let carrier = row_carrier.map(
        |novarocks_coordination::delivery::ResultRowCarrier::Relayed { kind, client_rows }| {
            RootCarrier { kind, client_rows }
        },
    );
    let novarocks_coordination::PlanSeal::Version(version) = description.plan_identity();
    let started_at = clock.now();
    let host_now = tokio::time::Instant::now();
    let start = LogicalStart {
        identity: initial_execution.query_id(),
        actor_instance: actor,
        policy: LogicalPolicy {
            effect: description.effect(),
            output: if internal {
                LogicalOutputMode::InternalResultStream
            } else if result_schema.is_some() {
                LogicalOutputMode::ResultStream
            } else {
                LogicalOutputMode::CompletionOnly
            },
            finish: match description.finish_boundary() {
                crate::preparation::ExecutionFinishBoundary::ClientEof => {
                    LogicalFinishBoundary::ClientEof
                }
                crate::preparation::ExecutionFinishBoundary::TaskCompletion => {
                    LogicalFinishBoundary::TaskCompletion
                }
                crate::preparation::ExecutionFinishBoundary::ComputationReady => {
                    LogicalFinishBoundary::ComputationReady
                }
            },
            root_carrier: carrier,
            internal_plan: internal.then_some(LogicalPlanIdentity(*version.as_bytes())),
        },
        budgets: LogicalBudgets {
            remote_cleanup_timeout: config.remote_cleanup_timeout,

            observation: ObservationBudgets {
                convergence: config.remote_cleanup_timeout,
            },
        },
        first_attempt: InitialAttempt { activation },
        statement_deadline: cancellation
            .deadline()
            .map(|at| started_at.saturating_add(at.saturating_duration_since(host_now))),

        started_at,
    };
    if let Err(error) = start.validate() {
        drop(stage);
        return fail_uninstalled_start(
            pending_owner,
            reply,
            QueryExecutionError::new(
                QueryExecutionErrorKind::InvalidRequest,
                format!("logical runtime start refused: {error:?}"),
            ),
        );
    }
    let consumer = if internal {
        ConsumerExecutor::new_internal(
            activation,
            carrier.expect("validated internal carrier"),
            description.plan_identity(),
            config.rows.delivery_capacity,
            observations,
        )
        .map(Some)
    } else if let Some(schema) = result_schema {
        ConsumerExecutor::new_client(
            activation,
            schema,
            carrier.expect("validated client carrier"),
            description.plan_identity(),
            config.rows.delivery_capacity,
            observations,
        )
        .map(|consumer| {
            Some(
                consumer.with_client_statement(source.decision.clone().map(|decision| {
                    decision as Arc<dyn novarocks_coordination::delivery::ClientFailure>
                })),
            )
        })
    } else {
        Ok(None)
    };
    let consumer = match consumer {
        Ok(original) => original,
        Err(error) => {
            drop(stage);
            return fail_uninstalled_start(pending_owner, reply, error);
        }
    };
    let governance = match GovernanceExecutor::new(activation, pending_owner.take(), stage) {
        Ok(original) => Arc::new(original),
        Err(refusal) => {
            drop(refusal.stage);
            return fail_uninstalled_start(
                PendingWorkOwner(Some(refusal.owner)),
                reply,
                refusal.error,
            );
        }
    };
    let reply = novarocks_coordination::delivery::StartSink::new(move |started| {
        let _ = reply.send(started.map(crate::api::ExecutionOutputObligation::from_start));
    });
    let consumer = Arc::new(match consumer {
        Some(original) => original.with_start_reply(requester, reply),
        None => ConsumerExecutor::new_completion(activation, requester, reply),
    });
    let backend = Arc::new(BackendExecutor::new(
        attempts,
        backend_body,
        Arc::downgrade(&source),
        registry.clone(),
        reservation.runtime_registration(),
        activation,
        Arc::new(schedule),
        clock,
        cancellation.clone(),
    ));
    let memory = reservation.bind_memory(memory_control);
    let executors = LogicalExecutors {
        memory,
        relay: Arc::new(RelayExecutor::new(scope, backend.clone(), consumer.clone())),
        backend,
        consumer: consumer.clone(),
        cancel: Arc::new(CancelObserver::new(cancellation)),
        governance: governance.clone(),
    };
    // No original body mutex is held when FA binds ports or makes a Source
    // visible. Every earlier header wake remains behind the Registry gate.
    drop(backend_guard);
    let InstalledRun {
        handle,
        run: execution,
    } = match installer.install(start.clone(), config.operation_wait_caps, executors) {
        Ok(installed) => installed,
        Err(refusal) => {
            let error = QueryExecutionError::new(
                QueryExecutionErrorKind::Rejected,
                format!("logical runtime installation refused: {refusal:?}"),
            );
            consumer.begin_supervised_failure(error);
            return Started {
                failure: governance.close_uninstalled().err(),
                run: None,
            };
        }
    };
    let failure = match reservation.install_runtime(&start, handle) {
        Ok(_) => None,
        Err(refusal) => {
            let error = registry_error(refusal.error);
            consumer.begin_supervised_failure(error.clone());
            // The writer still runs, and this close makes it release what
            // the installation built.
            refusal
                .installed
                .request_close(novarocks_logical_execution::input::RegistryClose::Shutdown);
            Some(error)
        }
    };
    Started {
        failure,
        run: Some(execution),
    }
}

pub(super) struct PendingWorkOwner(pub(super) Option<WorkOwner>);

impl PendingWorkOwner {
    fn owner(&self) -> &WorkOwner {
        self.0
            .as_ref()
            .expect("pending start retains its work owner")
    }

    fn take(&mut self) -> WorkOwner {
        self.0
            .take()
            .expect("pending start transfers its work owner once")
    }

    /// Actor control can be settled before installation; the fixed original
    /// Backend body/footer separately retains every preparation source until its
    /// actual close. This does not assert that all Backend custody has exited.
    pub(super) fn complete_uninstalled_failure(mut self) {
        self.take().complete_after_terminal_cancel_settled();
    }
}

impl Drop for PendingWorkOwner {
    fn drop(&mut self) {
        if let Some(owner) = self.0.take() {
            owner.complete_after_terminal_cancel_settled();
        }
    }
}

fn fail_uninstalled_start(
    owner: PendingWorkOwner,
    reply: oneshot::Sender<Result<ExecutionOutputObligation, QueryExecutionError>>,
    error: QueryExecutionError,
) -> Started {
    owner.complete_uninstalled_failure();
    let _ = reply.send(Err(error));
    Started {
        failure: None,
        run: None,
    }
}

pub(super) fn contract_error(
    error: crate::api::BackendExecutionContractError,
) -> QueryExecutionError {
    QueryExecutionError::from_execution(ExecutionFailureInput::new(
        error.failure_fact(),
        error.safe_detail(),
        ExecutionFailureSite::Coordinator,
    ))
}

pub(super) fn backend_open_error(error: LogicalBackendOpenError) -> QueryExecutionError {
    match error {
        LogicalBackendOpenError::Contract(error) => contract_error(error),
        LogicalBackendOpenError::Runtime(failure) => failure.error().clone(),
    }
}

fn placement_job_error(error: ExecutorRunError) -> QueryExecutionError {
    let fact = match &error {
        ExecutorRunError::Job(_) => QueryFailureReason::ExecutorWorkerPanicked.failure_fact(),
        ExecutorRunError::Cancelled(_) => QueryFailureReason::Cancelled.failure_fact(),
        ExecutorRunError::Submission(refusal) => refusal.failure_fact(),
    };
    tracing::error!(%error, "logical execution placement job failed");
    QueryExecutionError::from_execution(ExecutionFailureInput::new(
        fact,
        SafeDetail::truncating("logical execution placement job failed"),
        ExecutionFailureSite::Coordinator,
    ))
}

pub(super) fn backend_prepare_error(error: AttemptPreparationError) -> QueryExecutionError {
    match error {
        AttemptPreparationError::Contract(error) => contract_error(error),
        AttemptPreparationError::Runtime(failure) => failure.error().clone(),
    }
}

fn registry_error(error: LogicalExecutionRuntimeRegistryError) -> QueryExecutionError {
    QueryExecutionError::from_execution(ExecutionFailureInput::new(
        error.failure_fact(),
        error.safe_detail(),
        ExecutionFailureSite::Coordinator,
    ))
}

pub(super) fn pre_install_cancellation_error(reason: CancellationReason) -> QueryExecutionError {
    cancellation_error(
        reason,
        "logical execution cancelled before actor installation",
    )
}

pub(super) fn internal_consumer_panicked(message: &'static str) -> QueryExecutionError {
    QueryExecutionError::from_execution(ExecutionFailureInput::new(
        QueryFailureReason::InternalConsumerPanicked.failure_fact(),
        SafeDetail::truncating(message),
        ExecutionFailureSite::Coordinator,
    ))
}
