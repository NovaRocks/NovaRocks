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

//! Send and supervise the original failure cleanup on the control path.

use super::{
    ActorTransportExecutor, SendContext, SendKey, send,
    send_reports::{SendReports, SingleSendReply},
    send_source::control_work_resources,
    source_ports::{BodyOutcome, TransportCompletionObligation, TransportLeg},
};
use crate::task_execution::{
    host::custody::{
        CustodyRefusal, OriginalTransportJoinObligation, TransportRetirement,
        TransportRetirementError, TransportRetirementStep,
    },
    host::failure_lifecycle::{self, CleanupRequest, Decision, NodeCleanup},
    host::failure_supervisor::{FailureCleanupPort, FailureCleanupRequest, NodeResult},
    intent::{AckPayload, OperationAcknowledgement, OperationIntent},
    operation::OperationDispatchResult,
};
use futures::future::BoxFuture;
use novarocks_cluster_types::WorkerProcessId;
use novarocks_control_runtime::{
    completion::ReportSlot,
    exit_work::{HandoffCell, PanicPayload, PanicSink},
    reported_work::ReportedWork,
    transaction::{RuntimeError, ScopeHandle},
};
use novarocks_control_runtime_core::{identity::ReservationId, scope::WorkKind};
use novarocks_coordination_types::{AttemptActionId, MonotonicInstant};
use novarocks_execution_types::{
    NodeExecutionRef, NodeExecutionState, ReleaseOutcome, TaskOperationId,
    operation::OperationResult,
};
use novarocks_workload_control::WorkError;
use std::{
    collections::BTreeMap,
    convert::Infallible,
    future::{Future, poll_fn},
    num::NonZeroU64,
    pin::Pin,
    sync::{Arc, Mutex},
};
use tokio::{runtime::Handle, task::JoinError, time::Instant};

/// A one-operation projection of its actual reply. It keeps the Worker header
/// and node execution state without retaining a second canonical reply owner.
#[allow(
    dead_code,
    reason = "Failure convergence retains the original typed cleanup verdict with the attempt."
)]
pub(crate) struct CleanupReceipt {
    pub(crate) operation: TaskOperationId,
    pub(crate) release: Option<ReleaseOutcome>,
    confirmed: bool,
    pub(crate) dispatch: OperationDispatchResult,
    pub(crate) worker: Option<OperationResult<Infallible>>,
    pub(crate) node_execution_state: Option<NodeExecutionState>,
    pub(crate) governance: Option<WorkError>,
}
impl CleanupReceipt {
    fn observe(node: NodeExecutionRef, ack: &OperationAcknowledgement) -> Self {
        Self {
            operation: ack.operation_id(),
            release: match ack.payload() {
                AckPayload::Release { outcome, .. } => Some(*outcome),
                _ => None,
            },
            confirmed: failure_lifecycle::confirmed(node, ack),
            dispatch: ack.dispatch_result(),
            worker: ack.worker_header(),
            node_execution_state: match ack.payload() {
                AckPayload::NodeExecution(receipt) | AckPayload::Release { receipt, .. } => {
                    Some(receipt.state())
                }
                _ => None,
            },
            governance: ack.governance_failure().cloned(),
        }
    }
}

pub(crate) struct SingleSendResult {
    pub(crate) receipt: Option<CleanupReceipt>,
    pub(crate) body: Option<BodyOutcome>,
    pub(crate) handoff_failure: Option<PanicPayload>,
    pub(crate) join_failure: Option<JoinError>,
    pub(crate) work_panic: Option<PanicPayload>,
    pub(crate) cleanup_panic: Option<PanicPayload>,
}

#[must_use = "retain the original refusal or unresolved transport ownership"]
#[allow(
    dead_code,
    reason = "Unproven sends retain original results, cleanup work and panic custody."
)]
pub(crate) enum SingleSendError {
    WrongOwner,
    Runtime(RuntimeError),
    ControlPrepare(CustodyRefusal),
    Retire(
        TransportRetirementError,
        Box<TransportRetirement>,
        SingleSendResult,
    ),
    Header(
        Option<RuntimeError>,
        Box<TransportRetirement>,
        SingleSendResult,
    ),
    DrivePanic(PanicPayload, Box<TransportRetirement>, SingleSendResult),
}
impl SingleSendError {
    pub(crate) fn exit_unproven(&self) -> bool {
        matches!(
            self,
            Self::ControlPrepare(..) | Self::Retire(..) | Self::Header(..) | Self::DrivePanic(..)
        )
    }
}
impl std::fmt::Debug for SingleSendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::WrongOwner => f.write_str("WrongOwner"),
            Self::Runtime(error) => f.debug_tuple("Runtime").field(error).finish(),
            Self::ControlPrepare(error) => f.debug_tuple("Prepare").field(&error.error).finish(),
            Self::Header(error, ..) => f.debug_tuple("Header").field(error).finish(),
            Self::DrivePanic(..) => f.write_str("DrivePanic"),
            Self::Retire(error, ..) => {
                use TransportRetirementError::*;
                match error {
                    Custody(error) => f.debug_tuple("RetireCustody").field(error).finish(),
                    ReportInput(error) => f.debug_tuple("RetireReportInput").field(error).finish(),
                }
            }
        }
    }
}

pub(crate) struct FailureAttempt {
    pub(crate) request: CleanupRequest,
    pub(crate) result: Result<SingleSendResult, SingleSendError>,
}

impl FailureAttempt {
    pub(crate) fn confirmed(&self) -> bool {
        let result = match &self.result {
            Ok(result)
            | Err(
                SingleSendError::Retire(_, _, result)
                | SingleSendError::Header(_, _, result)
                | SingleSendError::DrivePanic(_, _, result),
            ) => result,
            Err(_) => return false,
        };
        result
            .receipt
            .as_ref()
            .is_some_and(|receipt| receipt.confirmed)
    }
}

/// The original logical owner takes raw local failures and exact Backend
/// verdicts together with the conservative remote residual.
pub(crate) trait FailureResidualPort: Send + 'static {
    fn finish(
        self: Box<Self>,
        original: FailureCleanupRequest,
        attempts: Vec<FailureAttempt>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>>;
}

pub(crate) struct BackendFailureCleanup {
    targets: Arc<BTreeMap<WorkerProcessId, SendContext>>,
    parent: ReservationId,
    executor: ActorTransportExecutor,
    residual: Box<dyn FailureResidualPort>,
}

impl BackendFailureCleanup {
    pub(crate) fn new(
        targets: Arc<BTreeMap<WorkerProcessId, SendContext>>,
        parent: ReservationId,
        executor: ActorTransportExecutor,
        residual: Box<dyn FailureResidualPort>,
    ) -> Self {
        Self {
            targets,
            parent,
            executor,
            residual,
        }
    }
}

impl FailureCleanupPort for BackendFailureCleanup {
    fn prepare(
        &self,
        mut node: NodeCleanup,
        cut: Option<MonotonicInstant>,
    ) -> BoxFuture<'static, NodeResult> {
        let request = node.request;
        let context = self
            .targets
            .get(&request.node_execution().worker_process_id())
            .cloned();
        if let (Some(ctx), Some(cut)) = (&context, cut) {
            let now = Instant::now();
            let remaining = cut.saturating_duration_since(ctx.clock.now());
            node.deadline = now + remaining.min(node.deadline.saturating_duration_since(now));
        }
        let deadline = node.deadline;
        let executor = self.executor.clone();
        let parent = self.parent;
        Box::pin(async move {
            match node.decide().await {
                Decision::Closed => NodeResult::Closed,
                Decision::Unconfirmed => NodeResult::Unconfirmed(request),
                Decision::Send => {
                    let result = match context {
                        Some(context) => {
                            BackendCleanupSender {
                                context: &context,
                                parent,
                                executor: &executor,
                            }
                            .send(request, deadline)
                            .await
                        }
                        None => Err(SingleSendError::WrongOwner),
                    };
                    NodeResult::Attempt(Box::new(FailureAttempt { request, result }))
                }
            }
        })
    }

    fn finish(
        self: Box<Self>,
        original: FailureCleanupRequest,
        attempts: Vec<FailureAttempt>,
    ) -> BoxFuture<'static, ()> {
        self.residual.finish(original, attempts)
    }
}

struct SingleSendBodyReport(Arc<SingleSendReply>);
impl TransportCompletionObligation for SingleSendBodyReport {
    fn body_finished(self: Box<Self>, outcome: BodyOutcome) {
        assert!(self.0.outcome.lock().unwrap().replace(outcome).is_none());
    }
}

/// Uses the original target's authenticated control client and a live cleanup
/// payer in the failed Scope.
struct BackendCleanupSender<'a> {
    context: &'a SendContext,
    parent: ReservationId,
    executor: &'a ActorTransportExecutor,
}
impl BackendCleanupSender<'_> {
    async fn send(
        &self,
        request: CleanupRequest,
        deadline: Instant,
    ) -> Result<SingleSendResult, SingleSendError> {
        let ctx = self.context;
        let gates = ctx.scope.gates().map_err(SingleSendError::Runtime)?;
        if !ctx.registration.matches_scope(&ctx.scope) || !gates.failed {
            return Err(SingleSendError::WrongOwner);
        }
        let operation = match request {
            CleanupRequest::Abort(r) => OperationIntent::AbortNodeExecution(r),
            CleanupRequest::Release(r) => OperationIntent::ReleaseNodeExecution(r),
        };
        let key = SendKey {
            operation: request.envelope().operation_id(),
            generation: AttemptActionId::new(NonZeroU64::MIN),
        };
        let guard = ctx
            .scope
            .reserve_child_next(
                gates.generation,
                self.parent,
                control_work_resources(),
                WorkKind::Settlement,
            )
            .map_err(SingleSendError::Runtime)?;
        let (work, mut capacity) = guard.bind(WorkKind::Settlement).expect("cleanup work");
        let header = work.retirement_observer();
        let report = ReportSlot::reserve_exit_observer_for_admitted(&mut capacity, ctx.observer)
            .expect("cleanup exit observer");
        let original = ReportedWork::try_new(work, capacity, report).expect("same cleanup work");
        let panic = PanicSink::new();
        let (owner, exit, launch) =
            OriginalTransportJoinObligation::prepare(original, ctx.observer, panic.clone())
                .map_err(SingleSendError::ControlPrepare)?;
        let reply = Arc::new(SingleSendReply {
            key,
            kind: operation.kind(),
            value: Mutex::new(None),
            outcome: Mutex::new(None),
        });
        let control = send::ApplySend {
            operations: vec![operation],
            keys: Arc::new([key]),
            transport: ctx.transport,
            client: ctx.client.clone(),
            reports: SendReports::Single(reply.clone()),
            clock: ctx.clock.clone(),
            generation: gates.generation,
            deadline,
        };
        let retirement = Box::new(TransportRetirement::new(owner));
        let _ = launch.spawn_transport(&self.executor.control, exit, |exit, _| {
            control.run(TransportLeg {
                exit,
                handoff: Arc::new(HandoffCell::new()),
                panic: panic.clone(),
                result: Box::new(SingleSendBodyReport(reply.clone())),
            })
        });
        finish_cleanup(
            request.node_execution(),
            &self.executor.data,
            &ctx.scope,
            header,
            panic,
            retirement,
            reply,
        )
        .await
    }
}

async fn finish_cleanup(
    node: NodeExecutionRef,
    executor: &Handle,
    scope: &ScopeHandle,
    header: novarocks_control_runtime::obligation::WorkRetirementObserver,
    panic: PanicSink,
    mut retirement: Box<TransportRetirement>,
    reply: Arc<SingleSendReply>,
) -> Result<SingleSendResult, SingleSendError> {
    let mut result = SingleSendResult {
        receipt: None,
        body: None,
        handoff_failure: None,
        join_failure: None,
        work_panic: None,
        cleanup_panic: None,
    };
    // The driver borrows the original retirement row. A panic while
    // advancing it returns that same owner with the raw cause.
    let drive = async {
        loop {
            let step = poll_fn(|cx| retirement.poll_step(executor, cx)).await;
            result.handoff_failure = result
                .handoff_failure
                .take()
                .or_else(|| retirement.original().take_handoff_failure());
            result.join_failure = result
                .join_failure
                .take()
                .or_else(|| retirement.original().take_join_failure());
            result.work_panic = result
                .work_panic
                .take()
                .or_else(|| retirement.original().take_work_panic());
            result.cleanup_panic = result.cleanup_panic.take().or_else(|| panic.take_cleanup());
            if let Some(ack) = reply.value.lock().unwrap().take() {
                assert!(
                    result
                        .receipt
                        .replace(CleanupReceipt::observe(node, &ack))
                        .is_none()
                );
            }
            if let Some(body) = reply.outcome.lock().unwrap().take() {
                assert!(result.body.replace(body).is_none());
            }
            match step {
                Ok(TransportRetirementStep::Retired) => {
                    break Ok(());
                }
                Ok(TransportRetirementStep::Advanced | TransportRetirementStep::Scanned) => {}
                Ok(TransportRetirementStep::Report(original)) => {
                    std::panic::resume_unwind(Box::new(original))
                }
                Err(error) => break Err(error),
            }
        }
    };
    match futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(drive)).await {
        Ok(Ok(())) => match scope.reap_observed_header(&header) {
            Ok(true) => Ok(result),
            Ok(false) => Err(SingleSendError::Header(None, retirement, result)),
            Err(error) => Err(SingleSendError::Header(Some(error), retirement, result)),
        },
        Ok(Err(error)) => Err(SingleSendError::Retire(error, retirement, result)),
        Err(panic) => Err(SingleSendError::DrivePanic(panic, retirement, result)),
    }
}
