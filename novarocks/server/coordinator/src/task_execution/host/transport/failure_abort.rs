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

//! Send and supervise the original failure Abort on the control path.

use super::{
    SendContext, SendKey, send,
    send_reports::{SendReports, SingleSendReply},
    send_source::control_work_resources,
    source_ports::{BodyOutcome, TransportCompletionObligation, TransportLeg},
};
use crate::{
    rpc::apply_send_owner::RegistrationFailure,
    task_execution::{
        host::custody::{
            CustodyRefusal, OriginalTransportJoinObligation, TransportRetirement,
            TransportRetirementError, TransportRetirementStep,
        },
        host::failure_supervisor::{FailureCleanupPort, FailureCleanupRequest},
        intent::{AckPayload, OperationAcknowledgement, OperationIntent},
        operation::OperationDispatchResult,
    },
};
use novarocks_attempt::input::SendGeneration;
use novarocks_cluster_types::WorkerProcessId;
use novarocks_control_runtime::{
    completion::ReportSlot,
    exit_work::{HandoffCell, PanicPayload, PanicSink},
    reported_work::ReportedWork,
    transaction::{RuntimeError, ScopeHandle},
};
use novarocks_control_runtime_core::{identity::ReservationId, scope::WorkKind};
use novarocks_coordination_types::AttemptActionId;
use novarocks_execution_types::{
    AbortParticipation, ParticipationState, TaskOperationId, operation::OperationResult,
};
use novarocks_workload_control::WorkError;
use std::{
    collections::{BTreeMap, VecDeque},
    convert::Infallible,
    future::{Future, poll_fn},
    num::NonZeroU64,
    pin::Pin,
    sync::{Arc, Mutex},
};
use tokio::{runtime::Handle, task::JoinError, time::Instant};

/// A one-operation projection of its actual reply. It keeps the Worker header
/// and participation state without retaining a second canonical reply owner.
#[allow(
    dead_code,
    reason = "Failure convergence retains the original typed abort verdict with the attempt."
)]
pub(crate) struct AbortReceipt {
    pub(crate) operation: TaskOperationId,
    pub(crate) dispatch: OperationDispatchResult,
    pub(crate) worker: Option<OperationResult<Infallible>>,
    pub(crate) participation_state: Option<ParticipationState>,
    pub(crate) governance: Option<WorkError>,
}
impl AbortReceipt {
    fn observe(ack: &OperationAcknowledgement) -> Self {
        Self {
            operation: ack.operation_id(),
            dispatch: ack.dispatch_result(),
            worker: ack.worker_header(),
            participation_state: match ack.payload() {
                AckPayload::Participation(receipt) => Some(receipt.state()),
                _ => None,
            },
            governance: ack.governance_failure().cloned(),
        }
    }
}

pub(crate) struct SingleSendResult {
    pub(crate) receipt: Option<AbortReceipt>,
    pub(crate) body: Option<BodyOutcome>,
    pub(crate) rejected_attachment: Option<RegistrationFailure>,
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
                    JoinFunding(error, _) => {
                        f.debug_tuple("RetireJoinFunding").field(error).finish()
                    }
                    BackendJoin(..) => f.write_str("RetireBackendJoin"),
                    MissingCleanup(..) => f.write_str("RetireMissingCleanup"),
                    StartCleanup(error, _) => f
                        .debug_tuple("RetireStartCleanup")
                        .field(&error.error)
                        .finish(),
                    BackendCleanup(..) => f.write_str("RetireBackendCleanup"),
                    Physical(..) => f.write_str("RetirePhysical"),
                    ReportInput(error) => f.debug_tuple("RetireReportInput").field(error).finish(),
                }
            }
        }
    }
}

pub(crate) struct FailureAbortAttempt {
    pub(crate) request: AbortParticipation,
    pub(crate) result: Result<SingleSendResult, SingleSendError>,
}

/// The original logical owner takes raw local failures and exact Backend
/// verdicts together with the conservative remote residual.
pub(crate) trait FailureResidualPort: Send + 'static {
    fn finish(
        self: Box<Self>,
        original: FailureCleanupRequest,
        attempts: Vec<FailureAbortAttempt>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>>;
}

pub(crate) struct BackendFailureCleanup {
    targets: Arc<BTreeMap<WorkerProcessId, SendContext>>,
    parent: ReservationId,
    executor: Handle,
    attempts: Vec<FailureAbortAttempt>,
    residual: Box<dyn FailureResidualPort>,
}

impl BackendFailureCleanup {
    pub(crate) fn new(
        targets: Arc<BTreeMap<WorkerProcessId, SendContext>>,
        parent: ReservationId,
        executor: Handle,
        residual: Box<dyn FailureResidualPort>,
    ) -> Self {
        let attempts = Vec::with_capacity(targets.len());
        Self {
            targets,
            parent,
            executor,
            attempts,
            residual,
        }
    }
}

impl FailureCleanupPort for BackendFailureCleanup {
    fn abort_once(
        &mut self,
        request: AbortParticipation,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            let result = if let Some(context) = self
                .targets
                .get(&request.participation().worker_process_id())
            {
                BackendAbortSender {
                    context,
                    parent: self.parent,
                    executor: &self.executor,
                }
                .send(request)
                .await
            } else {
                Err(SingleSendError::WrongOwner)
            };
            self.attempts.push(FailureAbortAttempt { request, result });
        })
    }

    fn finish(
        self: Box<Self>,
        original: FailureCleanupRequest,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(async move {
            self.residual.finish(original, self.attempts).await;
        })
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
struct BackendAbortSender<'a> {
    context: &'a SendContext,
    parent: ReservationId,
    executor: &'a Handle,
}
impl BackendAbortSender<'_> {
    async fn send(&self, request: AbortParticipation) -> Result<SingleSendResult, SingleSendError> {
        let ctx = self.context;
        let gates = ctx.scope.gates().map_err(SingleSendError::Runtime)?;
        if !ctx.registration.matches_scope(&ctx.scope) || !gates.failed {
            return Err(SingleSendError::WrongOwner);
        }
        let deadline = Instant::now() + request.envelope().max_wait().get();
        let operation = OperationIntent::AbortParticipation(request);
        let key = SendKey {
            operation: request.envelope().operation_id(),
            generation: SendGeneration::new(AttemptActionId::new(NonZeroU64::MIN)),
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
        let (work, mut capacity) = guard.bind(WorkKind::Settlement).expect("abort work");
        let header = work.retirement_observer();
        let report = ReportSlot::reserve_exit_observer_for_admitted(&mut capacity, ctx.observer)
            .expect("abort exit observer");
        let original = ReportedWork::try_new(work, capacity, report).expect("same abort work");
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
        let control = send::ControlSend {
            operations: vec![operation],
            keys: Arc::new([key]),
            transport: ctx.transport,
            client: ctx.client.clone(),
            reports: SendReports::Single(reply.clone()),
            clock: ctx.clock.clone(),
            lifecycle: None,
            generation: gates.generation,
            deadline,
        };
        let retirement = Box::new(TransportRetirement::new(
            owner,
            VecDeque::new(),
            ctx.observer,
        ));
        let _ = launch.spawn(self.executor, exit, |exit, _| {
            control.run(TransportLeg {
                exit,
                handoff: Arc::new(HandoffCell::new()),
                panic: panic.clone(),
                result: Box::new(SingleSendBodyReport(reply.clone())),
            })
        });
        finish_abort(self.executor, &ctx.scope, header, panic, retirement, reply).await
    }
}

async fn finish_abort(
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
        rejected_attachment: None,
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
            result.rejected_attachment = result
                .rejected_attachment
                .take()
                .or_else(|| retirement.take_rejected_attachment());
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
                        .replace(AbortReceipt::observe(&ack))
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
