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

//! Runner-owned perturbation at the task-protocol boundary.
//!
//! Most faults here drop an acknowledgement the backend already earned: the
//! operation linearized, its receipt exists, and only the answer is lost. That
//! is the whole point of that group. A fault that skipped the operation would
//! leave the backend and the coordinator agreeing that nothing happened, which no
//! replay rule has to survive; losing the answer to work that *did* happen is
//! the unknown outcome the protocol's exact-request replay exists for.
//!
//! Loss is reported as `DEADLINE_EXCEEDED`, which the coordinator's
//! `classify_apply_status` maps to a transport-unknown dispatch result, whose
//! prescribed coordinator action is exact-request replay. Anything else would
//! tell the coordinator the backend had answered.
//!
//! Two faults deliberately are not acknowledgement drops, because for them the
//! answer arriving is not what the case is about.
//! [`task_execution_failure_injected`] fails a task that was admitted and
//! started, which is the only way to observe the attempt-wide stand-down one
//! participant's failure must cause; and
//! [`restart_after_establish_participation`] holds an applied establish open so the
//! harness can replace that exact backend process, which is a process loss
//! rather than a lost message. Neither fabricates a success and neither skips
//! the operation it follows.
//!
//! A third group perturbs the dynamic-filter feedback this backend publishes
//! ([`corrupt_feedback_contract_digest`], [`force_feedback_unavailable`],
//! [`forge_feedback_foreign_attempt`]). They are not acknowledgement drops
//! either: feedback is a retained payload the coordinator polls, so there is no
//! answer to lose. They perturb the payload's own facts and are claimed at the
//! publication rather than where the sink is installed, because a fault
//! claimed at install time would say only that a carrier exists.
//!
//! A fourth group misstates one fact on the wire about an operation that
//! genuinely applied ([`create_task_rejected_after_apply`],
//! [`create_task_receipt_foreign_task`], [`task_status_foreign_process`]).
//! They are the task protocol's identity fences seen from the outside: the
//! backend's own state is untouched and correct, and only the value the
//! coordinator is told is wrong -- a verdict, an acknowledgement's task, or an
//! event's backend process. Requiring the operation to have applied first is
//! what makes them provable rather than merely red: a coordinator that failed to
//! fence any of the three would find real, working state behind the lie and
//! the query would succeed.
//!
//! Most faults fire once per arming: the trigger file is consumed by the
//! claim, so the replay that follows reaches an untouched boundary and settles
//! on the owner's idempotent verdict.
//!
//! [`restart_after_establish_participation`] retains the same binding
//! across header replays on this exact attempt and backend process,
//! so a separately submitted statement is untouched.
#![expect(
    clippy::result_large_err,
    reason = "The tonic service boundary must preserve Status without changing its generated signature."
)]

use std::{
    io::{Read, Write},
    net::Shutdown,
    os::unix::net::UnixStream,
};

use crate::test_controls::{RpcFaultClaim, RpcTestControls};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_dev_controls::QueryLifecycleFaultKind;
use novarocks_execution_types::QueryExecutionId;
use novarocks_execution_types::task_execution::identity::{ParticipationRef, TaskIdentity};
use novarocks_execution_types::task_execution::operation::OperationOutcome;
use novarocks_proto::novarocks as proto;

// The connection is identified by the accepting transport, never by a
// caller-supplied header or by an unauthenticated socket count.
pub(crate) struct SubscriptionWitness {
    connection: crate::rpc_server::SubscriptionConnection,
    participation: ParticipationRef,
    generation: u64,
}

impl SubscriptionWitness {
    pub(crate) fn new(
        connection: crate::rpc_server::SubscriptionConnection,
        request: &proto::SubscribeTaskStatusRequest,
    ) -> Result<Self, tonic::Status> {
        let decoded = novarocks_rpc_codec::operation::decode_revision_status_subscription(
            request,
            novarocks_rpc_codec::FieldPath::root("subscription_probe"),
        )
        .map_err(|e| tonic::Status::invalid_argument(e.to_string()))?;
        Ok(Self {
            connection,
            participation: decoded.participation,
            generation: decoded.generation.get(),
        })
    }

    fn record(&self, event: &str) {
        if !self.connection.scope.is_active() {
            return;
        }
        let execution = self.participation.query_execution_id();
        eprintln!(
            "{} backend={} execution_id={}:{}:{} generation={} connection_id={} peer={} event={event}",
            novarocks_observation_markers::PARTICIPATION_SUBSCRIPTION,
            self.participation.worker_process_id(),
            execution.query_id().high(),
            execution.query_id().low(),
            execution.attempt_id().get(),
            self.generation,
            self.connection.id,
            self.connection.peer
        );
    }
    pub(crate) fn observe(&self, result: &Result<proto::TaskStatusStreamEvent, tonic::Status>) {
        use proto::task_status_stream_event::Event;
        if let Ok(frame) = result {
            match frame.event.as_ref() {
                Some(Event::CatchUpComplete(_)) => self.record("caught_up"),
                Some(Event::FinalCounters(_)) => self.record("final_counters"),
                _ => {}
            }
        }
    }
}

impl Drop for SubscriptionWitness {
    fn drop(&mut self) {
        self.record("exited");
    }
}

pub(crate) fn participation_fault(
    controls: &RpcTestControls,
    participation: ParticipationRef,
    kind: QueryLifecycleFaultKind,
    marker: &str,
) -> Result<Option<RpcFaultClaim>, tonic::Status> {
    let execution = participation.query_execution_id();
    let Some(scope) =
        match_persistent(controls, kind, execution, participation.worker_process_id())?
    else {
        return Ok(None);
    };
    scope
        .record_hit()
        .map_err(tonic::Status::failed_precondition)?;
    eprintln!(
        "{marker} execution_id={}:{}:{} backend_index={} token={}",
        execution.query_id().high(),
        execution.query_id().low(),
        execution.attempt_id().get(),
        scope.backend_index,
        scope.token
    );
    Ok(Some(scope))
}

pub(crate) async fn hold_participation(
    controls: &RpcTestControls,
    participation: ParticipationRef,
    kind: QueryLifecycleFaultKind,
    marker: &str,
) -> Result<(), tonic::Status> {
    if let Some(scope) = participation_fault(controls, participation, kind, marker)? {
        scope
            .wait_for_action_end()
            .await
            .map_err(tonic::Status::failed_precondition)?;
    }
    Ok(())
}

/// Runs on the original blocking seal job without a registry or transport lock.
pub(crate) fn hold_seal(
    controls: &RpcTestControls,
    participation: ParticipationRef,
) -> Result<(), String> {
    let Some(scope) = participation_fault(
        controls,
        participation,
        QueryLifecycleFaultKind::RuntimeFilterSealHold,
        novarocks_observation_markers::PARTICIPATION_RUNTIME_FILTER_SEAL_HELD,
    )
    .map_err(|e| e.to_string())?
    else {
        return Ok(());
    };
    let cancellation = scope.cancellation();
    while cancellation.is_active() && !scope.action_ended()? {
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    Ok(())
}

/// Drop a reply only once the entire first batch has reached its per-item decisions.
pub(crate) fn completed_first_batch(
    controls: &RpcTestControls,
    participation: ParticipationRef,
    response: &proto::ApplyTaskOperationsResponse,
) -> Result<(), tonic::Status> {
    let receipt = response
        .header_receipt
        .as_ref()
        .ok_or_else(|| tonic::Status::internal("missing header receipt"))?;
    let outcome = novarocks_rpc_codec::operation::decode_receipt_header(
        receipt,
        novarocks_rpc_codec::FieldPath::root("header_receipt"),
    )
    .map_err(|e| tonic::Status::internal(e.to_string()))?
    .outcome();
    let accepted=response.receipts.iter().filter(|r|matches!(r.result.as_ref(),Some(proto::task_operation_receipt::Result::Verdict(v)) if v.outcome==proto::TaskOperationOutcome::Accepted as i32)).count();
    let execution = participation.query_execution_id();
    eprintln!(
        "{} backend={} execution_id={}:{}:{} tasks={} accepted={accepted} outcome={outcome:?}",
        novarocks_observation_markers::PARTICIPATION_FIRST_BATCH,
        participation.worker_process_id(),
        execution.query_id().high(),
        execution.query_id().low(),
        execution.attempt_id().get(),
        response.receipts.len()
    );
    establish_participation_ack_dropped(controls, participation, outcome)
}

/// Selects a finite direct hold only for the exact nominated admission participation.
pub fn claim_rpc_ingress_hold(
    controls: &RpcTestControls,
    request: &tonic::Request<proto::ApplyTaskOperationsRequest>,
) -> Result<Option<crate::test_controls::RpcHoldClaim>, tonic::Status> {
    let Some(token) = request.metadata().get("x-novarocks-ingress-hold-token") else {
        return Ok(None);
    };
    let token = token
        .to_str()
        .map_err(|_| tonic::Status::invalid_argument("RPC ingress hold token is not ASCII"))?;
    claim_batch_hold(controls, request.get_ref(), "ingress-hold", Some(token))
}
pub fn claim_rpc_registry_hold(
    controls: &RpcTestControls,
    request: &proto::ApplyTaskOperationsRequest,
) -> Result<Option<crate::test_controls::RpcHoldClaim>, tonic::Status> {
    claim_batch_hold(controls, request, "registry-hold", None)
}
fn claim_batch_hold(
    controls: &RpcTestControls,
    request: &proto::ApplyTaskOperationsRequest,
    action: &str,
    token: Option<&str>,
) -> Result<Option<crate::test_controls::RpcHoldClaim>, tonic::Status> {
    let operations = novarocks_rpc_codec::operation::decode_ordinary_operation_batch(
        request,
        novarocks_rpc_codec::TransportBudget::DEFAULT,
        novarocks_rpc_codec::FieldPath::root("hold_target"),
        std::time::Instant::now(),
    )
    .map_err(|error| tonic::Status::invalid_argument(error.to_string()))?;
    if let Some(header) = operations.creation_header {
        return controls
            .claim_participation_hold(action, header.participation(), token)
            .map_err(tonic::Status::failed_precondition);
    }
    Ok(None)
}
pub fn hold_rpc_registry_lock(
    mut claim: crate::test_controls::RpcHoldClaim,
    request_deadline: std::time::Instant,
) -> Result<(), tonic::Status> {
    let path = novarocks_dev_controls::registry_hold_socket_path(&claim.token)
        .map_err(tonic::Status::invalid_argument)?;
    let marker = format!(
        "NIR1 {} {} {}\n",
        claim.backend_index, claim.process_id, claim.token
    );
    hold_socket(&path, marker.as_bytes(), &mut claim, request_deadline)
        .map_err(tonic::Status::failed_precondition)
}
/// Holds this same admitted RPC ordinary request before Worker transfer.
/// The original RPC future retains its real permit/raw input; socket and
/// cancellation readiness use the existing Tokio reactor without another task.
pub async fn hold_rpc_ingress_ordinary_request(
    mut claim: crate::test_controls::RpcHoldClaim,
    request_deadline: std::time::Instant,
) -> Result<(), tonic::Status> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let path = novarocks_dev_controls::rpc_ingress_hold_socket_path(&claim.token)
        .map_err(tonic::Status::invalid_argument)?;
    let marker = format!(
        "NIH1 {} {} {}\n",
        claim.backend_index, claim.process_id, claim.token
    );
    let cancellation = claim.cancellation();
    let deadline = request_deadline
        .min(cancellation.deadline())
        .min(std::time::Instant::now() + std::time::Duration::from_secs(30));
    if !cancellation.is_active() || std::time::Instant::now() >= deadline {
        return Ok(());
    }
    let rendezvous = async {
        let mut stream = tokio::net::UnixStream::connect(&path)
            .await
            .map_err(|error| format!("connect Hold runner: {error}"))?;
        stream
            .write_all(marker.as_bytes())
            .await
            .map_err(|error| format!("write Hold identity: {error}"))?;
        stream.shutdown().await.map_err(|error| error.to_string())?;
        claim.record_hit()?;
        let mut release = [0_u8; 1];
        stream
            .read_exact(&mut release)
            .await
            .map_err(|error| format!("Hold runner read failed: {error}"))?;
        if release != *b"R" {
            return Err("Hold runner disconnected or sent an invalid release".into());
        }
        Ok::<(), String>(())
    };
    tokio::select! {
        biased;
        _ = cancellation.cancelled() => Err(tonic::Status::failed_precondition(
            "Hold session closed or original deadline elapsed")),
        result = tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), rendezvous) => {
            result.map_err(|_| tonic::Status::failed_precondition(
                "Hold session closed or original deadline elapsed"))?
                .map_err(tonic::Status::failed_precondition)
        }
    }
}

fn hold_socket(
    path: &std::path::Path,
    marker: &[u8],
    claim: &mut crate::test_controls::RpcHoldClaim,
    request_deadline: std::time::Instant,
) -> Result<(), String> {
    let cancellation = claim.cancellation();
    let deadline = request_deadline
        .min(cancellation.deadline())
        .min(std::time::Instant::now() + std::time::Duration::from_secs(30));
    if !cancellation.is_active() || std::time::Instant::now() >= deadline {
        return Ok(());
    }
    let mut stream = match novarocks_dev_controls::liveness::connect_until(path, deadline, || {
        !cancellation.is_active()
    }) {
        Ok(stream) => stream,
        Err(_) if !cancellation.is_active() || std::time::Instant::now() >= deadline => {
            return Ok(());
        }
        Err(error) => return Err(format!("connect Hold runner: {error}")),
    };
    if !cancellation.is_active() || std::time::Instant::now() >= deadline {
        return Ok(());
    }
    stream
        .set_write_timeout(Some(
            deadline.saturating_duration_since(std::time::Instant::now()),
        ))
        .map_err(|error| error.to_string())?;
    stream
        .write_all(marker)
        .map_err(|error| format!("write Hold identity: {error}"))?;
    stream
        .shutdown(Shutdown::Write)
        .map_err(|error| error.to_string())?;
    claim.record_hit()?;
    read_release(&mut stream, &cancellation, deadline, false)
}
fn read_release(
    stream: &mut UnixStream,
    cancellation: &novarocks_dev_controls::scope::ControlCancellation,
    deadline: std::time::Instant,
    allow_eof: bool,
) -> Result<(), String> {
    read_release_with_end(stream, cancellation, deadline, allow_eof, || Ok(false))
}
fn read_release_with_end(
    stream: &mut UnixStream,
    cancellation: &novarocks_dev_controls::scope::ControlCancellation,
    deadline: std::time::Instant,
    allow_eof: bool,
    ended: impl Fn() -> Result<bool, String>,
) -> Result<(), String> {
    let mut release = [0_u8; 1];
    while cancellation.is_active() && std::time::Instant::now() < deadline {
        if ended()? {
            return Ok(());
        }
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            break;
        }
        stream
            .set_read_timeout(Some(remaining.min(std::time::Duration::from_millis(20))))
            .map_err(|error| error.to_string())?;
        let read = stream.read(&mut release);
        if ended()? {
            return Ok(());
        }
        match read {
            Ok(0) if allow_eof => return Ok(()),
            Ok(1) if release == *b"R" && !allow_eof => return Ok(()),
            Ok(_) => {
                return Err("Hold runner disconnected or sent an invalid release".into());
            }
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
                ) => {}
            Err(error) => return Err(format!("Hold runner read failed: {error}")),
        }
    }
    if ended()? {
        return Ok(());
    }
    Err("Hold session closed or original deadline elapsed".into())
}

/// Drops the acknowledgement of one applied `ParticipationCreationHeader`.
pub fn establish_participation_ack_dropped(
    controls: &RpcTestControls,
    participation: ParticipationRef,
    outcome: OperationOutcome,
) -> Result<(), tonic::Status> {
    if outcome != OperationOutcome::Accepted {
        return Ok(());
    }
    drop_participation_ack(
        controls,
        QueryLifecycleFaultKind::ParticipationCreationHeaderAckDrop,
        novarocks_observation_markers::PARTICIPATION_HEADER_ACK_DROPPED,
        "runner-owned ParticipationCreationHeader acknowledgement dropped after the participation was installed",
        participation,
    )
}

/// What a task whose execution this fault failed reports as its cause.
///
/// It names the fault rather than an engine condition on purpose: this text
/// reaches the client through the attempt's termination cause, and a message
/// that read like a real execution error would make an injected failure
/// indistinguishable from a genuine one in a test log.
pub const TASK_EXECUTION_FAILURE_DETAIL: &str =
    "runner-owned task execution failure injected after the task started";

/// Fails one admitted task's local execution.
///
/// Claimed on the creation path, where a malformed arming can still be
/// reported as a typed rejection, and applied by the worker thread once the
/// task has published RUNNING. The task is therefore genuinely admitted and
/// genuinely started before it fails, which is what makes the resulting
/// stand-down the attempt's answer to a participant failure rather than to a
/// refused create.
///
/// It fires once per arming, so a second task of the same attempt runs
/// untouched and its termination is caused by the first one's failure rather
/// than by another injection.
pub fn task_execution_failure_injected(
    controls: &RpcTestControls,
    identity: TaskIdentity,
    root_result: bool,
) -> Result<Option<RpcFaultClaim>, String> {
    let ordinary = controls.claim_task(
        QueryLifecycleFaultKind::TaskExecutionFailure,
        identity,
        false,
    )?;
    if ordinary.is_some() {
        return Ok(ordinary);
    }
    let held_convergence = controls.claim_task(
        QueryLifecycleFaultKind::TaskExecutionFailureHoldConvergence,
        identity,
        false,
    )?;
    if held_convergence.is_some() || !root_result {
        return Ok(held_convergence);
    }
    // The caller derives this capability from its actual installed Root channel.
    // An ordinary Task must leave the Root-only action unclaimed.
    claim_by_detail(
        controls,
        QueryLifecycleFaultKind::RootTaskExecutionFailureBeforeData,
        identity.query_execution_id(),
        identity.worker_process_id(),
    )
}
#[derive(Debug)]
enum TaskExecutionFaultFailure {
    Injected,
    PreparedExitInjected,
    Evidence(novarocks_execution_types::failure::BoundedDetail),
}
impl std::fmt::Display for TaskExecutionFaultFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Injected => f.write_str(TASK_EXECUTION_FAILURE_DETAIL),
            Self::PreparedExitInjected => f.write_str(
                "runner-owned task preparation failure injected after kernel preparation",
            ),
            Self::Evidence(detail) => {
                write!(f, "Task execution fault evidence failed: {detail}")
            }
        }
    }
}
impl std::error::Error for TaskExecutionFaultFailure {}
impl novarocks_execution_types::failure::FailureProjection for TaskExecutionFaultFailure {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        FailureFact::new(
            FailureClass::Unexpected,
            FailureReason::new(
                domain::RPC,
                std::num::NonZeroU16::new(match self {
                    Self::Injected | Self::PreparedExitInjected => 20,
                    Self::Evidence(_) => 21,
                })
                .unwrap(),
            ),
        )
    }
}
pub fn injected_task_execution_failure() -> novarocks_execution::runtime::task::ExecutionFailure {
    novarocks_execution::runtime::task::ExecutionFailure::from_domain(
        TaskExecutionFaultFailure::Injected,
    )
}
pub(crate) fn injected_prepared_task_failure()
-> novarocks_execution::runtime::task::ExecutionFailure {
    novarocks_execution::runtime::task::ExecutionFailure::from_domain(
        TaskExecutionFaultFailure::PreparedExitInjected,
    )
}
pub fn record_task_execution_failure(
    identity: TaskIdentity,
    scope: &RpcFaultClaim,
) -> novarocks_execution::runtime::task::ExecutionResult<()> {
    scope.record_hit().map_err(|detail| {
        novarocks_execution::runtime::task::ExecutionFailure::from_domain(
            TaskExecutionFaultFailure::Evidence(
                novarocks_execution_types::failure::BoundedDetail::truncating(&detail),
            ),
        )
    })?;
    let execution = identity.query_execution_id();
    eprintln!(
        "{} execution_id={}:{}:{} stage={} task={} backend_index={} token={}",
        novarocks_observation_markers::TASK_EXECUTION_FAILURE_INJECTED,
        execution.query_id().high(),
        execution.query_id().low(),
        execution.attempt_id().get(),
        identity.stage_id().get(),
        identity.task_id().get(),
        scope.backend_index,
        scope.token,
    );
    Ok(())
}

/// Holds one applied `ParticipationCreationHeader` open until this process is gone.
///
/// The participation is installed before the wait begins, so the process the harness
/// replaces is one that really did admit this attempt. Without the wait a
/// short query can finish between the marker and the harness's kill, which
/// proves nothing about loss after admission -- the same reason the retired
/// protocol's restart rendezvous waited at its own applied Init.
///
/// It returns normally if the wait runs out. The harness is the only thing
/// that ends this wait deliberately, so a timeout means the harness never
/// acted, and reporting that as a backend error would blame this process for
/// the harness's own missed deadline.
///
/// # Why the arming is matched rather than consumed
///
/// The hold has to cover every establish of this attempt, not just the one it
/// started on, and the protocol guarantees there will be more. The coordinator
/// requests `MaxWait::DEFAULT_CREATE` (15 s) for an `UpdateParticipation` while
/// this rendezvous waits up to 30 s, so a hold that outlasts the coordinator's own
/// wait is the normal case: the operation times out client-side and
/// `ParticipationOwner` replays the exact same request.
///
/// That replay reaches a process whose participation is already installed, so the
/// registry answers `Idempotent` -- and `is_applied()` counts `Idempotent`, so
/// the coordinator would mark the establish acknowledged and leave the
/// pre-ready window before process replacement. The case must exercise loss
/// before that acknowledgement. Neither loss permits restarting the attempt.
///
/// So a one-shot claim is the wrong shape here. The arming is matched without
/// being consumed, and every establish delivery is withheld until the process
/// is replaced. Returning an immediate deadline for an idempotent replay would
/// let the coordinator mint another establish authorization before the runner can
/// complete the replacement, turning this process-loss rendezvous into an
/// artificial authorization-budget failure.
///
/// The hold itself is armed immediately before the registry applies the
/// establish. A create can already be waiting on the registry's creation gate;
/// recording the hold only after the establish returns would let that waiter
/// reserve a task in the narrow gate-open interval before this handler publishes
/// its marker.
pub fn arm_restart_after_establish_participation(
    controls: &RpcTestControls,
    participation: ParticipationRef,
) -> Result<(), tonic::Status> {
    let execution = participation.query_execution_id();
    let Some(scope) = match_persistent(
        controls,
        QueryLifecycleFaultKind::RestartAfterParticipationCreationHeader,
        execution,
        participation.worker_process_id(),
    )?
    else {
        return Ok(());
    };
    controls.arm_restart(participation, scope);
    Ok(())
}

const RESTART_WAIT: std::time::Duration = std::time::Duration::from_secs(30);
const RESTART_POLL: std::time::Duration = std::time::Duration::from_millis(1);

pub fn restart_after_establish_participation(
    controls: &RpcTestControls,
    participation: ParticipationRef,
    outcome: OperationOutcome,
) -> Result<(), tonic::Status> {
    if !matches!(
        outcome,
        OperationOutcome::Accepted | OperationOutcome::Idempotent
    ) {
        controls.disarm_restart(participation);
        return Ok(());
    }
    let execution = participation.query_execution_id();
    let Some(scope) = controls.restart_claim(participation) else {
        return Ok(());
    };
    if outcome == OperationOutcome::Accepted {
        eprintln!(
            "{} execution_id={}:{}:{} backend_index={} process_id={} token={}",
            novarocks_observation_markers::PARTICIPATION_HEADER_OBSERVED,
            execution.query_id().high(),
            execution.query_id().low(),
            execution.attempt_id().get(),
            scope.backend_index,
            scope.process_id,
            scope.token,
        );
    }
    notify_runner_of_restart_after_establish(&scope)?;
    wait_for_runner_owned_restart(&scope);
    if outcome == OperationOutcome::Accepted {
        controls.disarm_restart(participation);
    }
    Ok(())
}

/// The original RPC retains the actual Worker delivery while its
/// already-applied establish waits for the runner. Idempotent replays enter
/// the same hold; they cannot make an unacknowledged participation ControlReady.
pub async fn restart_after_establish_participation_async(
    controls: &RpcTestControls,
    participation: ParticipationRef,
    outcome: OperationOutcome,
    original_deadline: std::time::Instant,
) -> Result<(), tonic::Status> {
    if !matches!(
        outcome,
        OperationOutcome::Accepted | OperationOutcome::Idempotent
    ) {
        controls.disarm_restart(participation);
        return Ok(());
    }
    let Some(scope) = controls.restart_claim(participation) else {
        return Ok(());
    };
    if scope
        .action_ended()
        .map_err(tonic::Status::failed_precondition)?
    {
        // Dropping one RPC does not retire its finite action. Once the actual
        // action ends, a later replay must not reconnect its old rendezvous.
        controls.disarm_restart(participation);
        return Ok(());
    }
    if outcome == OperationOutcome::Accepted {
        let execution = participation.query_execution_id();
        eprintln!(
            "{} execution_id={}:{}:{} backend_index={} process_id={} token={}",
            novarocks_observation_markers::PARTICIPATION_HEADER_OBSERVED,
            execution.query_id().high(),
            execution.query_id().low(),
            execution.attempt_id().get(),
            scope.backend_index,
            scope.process_id,
            scope.token,
        );
    }
    notify_runner_of_restart_after_establish_async(&scope, original_deadline).await?;
    wait_for_restart_after_establish_participation_async(
        controls,
        participation,
        original_deadline,
    )
    .await?;
    if outcome == OperationOutcome::Accepted {
        controls.disarm_restart(participation);
    }
    Ok(())
}

/// Wait before Task R handoff, using the same finite claim, release author and
/// original request deadline. No spawned work outlives the original RPC.
pub async fn wait_for_restart_after_establish_participation_async(
    controls: &RpcTestControls,
    participation: ParticipationRef,
    original_deadline: std::time::Instant,
) -> Result<(), tonic::Status> {
    let Some(scope) = controls.restart_claim(participation) else {
        return Ok(());
    };
    let cancellation = scope.cancellation();
    let deadline = original_deadline
        .min(cancellation.deadline())
        .min(std::time::Instant::now() + RESTART_WAIT);
    let release = novarocks_dev_controls::trigger_path(
        scope.root(),
        scope.backend_index,
        QueryLifecycleFaultKind::RestartAfterParticipationCreationHeader,
    )
    .with_extension("release");
    while cancellation.is_active() && std::time::Instant::now() < deadline {
        if !restart_after_establish_participation_holds_task_creation(controls, participation) {
            return Ok(());
        }
        // The original selected action may end while its role remains alive.
        // That is a release author, not proof that Worker work has exited.
        if scope
            .action_ended()
            .map_err(tonic::Status::failed_precondition)?
        {
            return Ok(());
        }
        match std::fs::read_to_string(&release) {
            Ok(token) if token.trim() == scope.token => {
                let _ = std::fs::remove_file(&release);
                return Ok(());
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(tonic::Status::failed_precondition(format!(
                    "read original restart release: {error}",
                )));
            }
        }
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Ok(()),
            _ = tokio::time::sleep_until(tokio::time::Instant::from_std(
                deadline.min(std::time::Instant::now() + RESTART_POLL),
            )) => {},
        }
    }
    Ok(())
}

async fn notify_runner_of_restart_after_establish_async(
    scope: &RpcFaultClaim,
    original_deadline: std::time::Instant,
) -> Result<(), tonic::Status> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let path = novarocks_dev_controls::restart_after_establish_rendezvous_socket_path(&scope.token)
        .map_err(tonic::Status::failed_precondition)?;
    let cancellation = scope.cancellation();
    let deadline = original_deadline
        .min(cancellation.deadline())
        .min(std::time::Instant::now() + RESTART_WAIT);
    if !cancellation.is_active() || std::time::Instant::now() >= deadline {
        return Ok(());
    }
    let rendezvous = async {
        let mut stream = tokio::net::UnixStream::connect(path)
            .await
            .map_err(|error| {
                format!("restart-after-establish runner rendezvous is unavailable: {error}")
            })?;
        stream
            .write_all(scope.token.as_bytes())
            .await
            .map_err(|error| format!("write restart-after-establish rendezvous token: {error}"))?;
        stream.shutdown().await.map_err(|error| {
            format!("close restart-after-establish rendezvous write side: {error}")
        })?;
        scope.record_hit()?;
        let mut byte = [0_u8; 1];
        match stream.read(&mut byte).await {
            Ok(0) => Ok(()),
            Ok(_) => Err("backend restart runner sent an invalid release instead of EOF".into()),
            Err(error) => Err(format!("backend restart runner read failed: {error}")),
        }
    };
    tokio::select! {
        biased;
        _ = cancellation.cancelled() => Err(tonic::Status::failed_precondition(
            "Hold session closed or original deadline elapsed")),
        result = tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), rendezvous) => {
            result.map_err(|_| tonic::Status::failed_precondition(
                "Hold session closed or original deadline elapsed"))?
                .map_err(tonic::Status::failed_precondition)
        }
    }
}

/// Holds task creation for an establish rendezvous that has already published
/// its marker.
///
/// The establish RPC and task-create RPCs have distinct gRPC handlers. Parking
/// only the former leaves a scheduler race in which a parallel create can be
/// admitted after the marker but before the runner kills the process. That is
/// a different failure boundary from the one this fault claims to construct:
/// the participation would become ControlReady before the process loss. The hold is
/// scoped to the exact participation and exists only while the accepted establish is
/// parked, so it neither changes normal admission nor broadens the fault to
/// other attempts.
pub fn restart_after_establish_participation_holds_task_creation(
    controls: &RpcTestControls,
    participation: ParticipationRef,
) -> bool {
    controls.restart_claim(participation).is_some()
}

/// Waits for the exact runner-owned restart that holds this participation's task
/// creation. The scope was validated when the accepted establish armed the
/// hold, so the registry can call this at its linearization point without
/// re-reading fault configuration while it owns its lock.
pub fn wait_for_restart_after_establish_participation(
    controls: &RpcTestControls,
    participation: ParticipationRef,
) {
    if let Some(scope) = controls.restart_claim(participation) {
        wait_for_runner_owned_restart(&scope);
    }
}

/// RPC fault adapter for the Worker task-creation gate.
pub struct RestartAfterEstablishTaskCreationGate(pub std::sync::Arc<RpcTestControls>);

impl novarocks_worker::TaskCreationGate for RestartAfterEstablishTaskCreationGate {
    fn holds_task_creation(&self, participation: ParticipationRef) -> bool {
        restart_after_establish_participation_holds_task_creation(&self.0, participation)
    }

    fn wait_for_task_creation_release(&self, participation: ParticipationRef) {
        wait_for_restart_after_establish_participation(&self.0, participation);
    }
}

/// Blocks until this process is replaced, this exact arming is released, or
/// the wait runs out.
///
/// Being killed is the normal end: the harness replaces the process while
/// this thread is parked, so the wait usually ends with the process rather
/// than with a release. The release path exists so a harness that only wants
/// the rendezvous, without a replacement, can let the establish answer.
fn wait_for_runner_owned_restart(scope: &RpcFaultClaim) {
    let root = scope.root();
    let release = novarocks_dev_controls::trigger_path(
        root,
        scope.backend_index,
        QueryLifecycleFaultKind::RestartAfterParticipationCreationHeader,
    )
    .with_extension("release");
    let deadline = std::time::Instant::now() + RESTART_WAIT;
    while scope.cancellation().is_active() && std::time::Instant::now() < deadline {
        match std::fs::read_to_string(&release) {
            Ok(token) if token.trim() == scope.token => {
                let _ = std::fs::remove_file(&release);
                return;
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return,
        }
        std::thread::sleep(RESTART_POLL);
    }
}

/// Hands the accepted establish directly to the runner-owned process-loss
/// action before leaving the RPC handler.
///
/// A log marker is proof, not synchronization: a polling harness can observe
/// it after the coordinator already spent its exact request's authorization
/// budget. The socket is bound before the query begins. The BE writes its
/// token and waits for EOF; the runner deliberately keeps the connection open
/// until it has completed the restart action, whose first operation kills this
/// process. EOF is therefore the runner's acknowledgement, without admitting
/// another establish while the action is still pending.
fn notify_runner_of_restart_after_establish(scope: &RpcFaultClaim) -> Result<(), tonic::Status> {
    let path = novarocks_dev_controls::restart_after_establish_rendezvous_socket_path(&scope.token)
        .map_err(|error| tonic::Status::failed_precondition(error.to_string()))?;
    let deadline = (std::time::Instant::now() + RESTART_WAIT).min(scope.cancellation().deadline());
    let mut stream = match novarocks_dev_controls::liveness::connect_until(&path, deadline, || {
        !scope.cancellation().is_active()
    }) {
        Ok(stream) => stream,
        Err(_) if !scope.cancellation().is_active() => return Ok(()),
        Err(error) => {
            return Err(tonic::Status::failed_precondition(format!(
                "restart-after-establish runner rendezvous is unavailable: {error}"
            )));
        }
    };
    if !scope.cancellation().is_active() || std::time::Instant::now() >= deadline {
        return Ok(());
    }
    stream
        .set_write_timeout(Some(
            deadline
                .saturating_duration_since(std::time::Instant::now())
                .max(std::time::Duration::from_nanos(1)),
        ))
        .map_err(|error| {
            tonic::Status::internal(format!("set restart rendezvous write deadline: {error}"))
        })?;
    stream.write_all(scope.token.as_bytes()).map_err(|error| {
        tonic::Status::internal(format!(
            "write restart-after-establish rendezvous token: {error}"
        ))
    })?;
    stream.shutdown(Shutdown::Write).map_err(|error| {
        tonic::Status::internal(format!(
            "close restart-after-establish rendezvous write side: {error}"
        ))
    })?;
    scope
        .record_hit()
        .map_err(tonic::Status::failed_precondition)?;
    read_release(&mut stream, &scope.cancellation(), deadline, true)
        .map_err(tonic::Status::failed_precondition)
}

/// Drops the acknowledgement of a task update that both carried splits and
/// closed its plan node.
///
/// The retired `TaskUpdate` RPC claimed this fault in its own handler. The
/// cutover moved split delivery onto `ApplyTaskOperations`, so the claim has
/// to move with it -- otherwise the fault is armed, nothing consumes it, the
/// query succeeds untouched, and the case asserting the drop waits out its
/// whole budget for a marker that no longer has an emitter.
///
/// Only a terminal, non-empty delivery claims it. A malformed, refused or
/// non-terminal one must leave the token for the real terminal
/// acknowledgement, which is the case's actual subject.
pub fn task_update_terminal_ack_dropped(
    controls: &RpcTestControls,
    identity: TaskIdentity,
    outcome: OperationOutcome,
    terminal_nonempty: bool,
    activate: impl FnOnce() -> Result<(), String>,
) -> Result<(), tonic::Status> {
    if !terminal_nonempty || outcome != OperationOutcome::Accepted {
        return Ok(());
    }
    let execution = identity.query_execution_id();
    let Some(scope) = claim(
        controls,
        QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop,
        execution,
        identity.worker_process_id(),
    )?
    else {
        return Ok(());
    };
    activate().map_err(tonic::Status::failed_precondition)?;
    scope
        .record_hit()
        .map_err(tonic::Status::failed_precondition)?;
    eprintln!(
        "{} execution_id={}:{}:{} backend_index={} token={}",
        novarocks_observation_markers::TASK_UPDATE_TERMINAL_ACK_DROPPED,
        execution.query_id().high(),
        execution.query_id().low(),
        execution.attempt_id().get(),
        scope.backend_index,
        scope.token,
    );
    Err(tonic::Status::deadline_exceeded(
        "runner-owned TaskUpdate terminal acknowledgement dropped after acceptance",
    ))
}

/// Park the same decoded Create and admitted ingress before Worker handoff.
/// The original RPC owns this socket, finite action and absolute deadline.
pub async fn create_task_before_worker_hold_async(
    controls: &RpcTestControls,
    identity: TaskIdentity,
    outbound_edges: usize,
    original_deadline: std::time::Instant,
) -> Result<(), tonic::Status> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let Some(scope) = controls
        .claim_task(
            QueryLifecycleFaultKind::CreateTaskBeforeWorkerHold,
            identity,
            true,
        )
        .map_err(tonic::Status::failed_precondition)?
    else {
        return Ok(());
    };
    let cancellation = scope.cancellation();
    let deadline = original_deadline
        .min(cancellation.deadline())
        .min(std::time::Instant::now() + std::time::Duration::from_secs(30));
    if scope
        .action_ended()
        .map_err(tonic::Status::failed_precondition)?
        || !cancellation.is_active()
        || std::time::Instant::now() >= deadline
    {
        return Ok(());
    }
    let execution = identity.query_execution_id();
    let payload = format!(
        "token={} execution_id={}:{}:{} stage={} task={} backend_index={} process_id={} outbound_edges={}\n",
        scope.token,
        execution.query_id().high(),
        execution.query_id().low(),
        execution.attempt_id().get(),
        identity.stage_id().get(),
        identity.task_id().get(),
        scope.backend_index,
        identity.worker_process_id(),
        outbound_edges,
    );
    let path = novarocks_dev_controls::create_before_worker_rendezvous_socket_path(&scope.token)
        .map_err(tonic::Status::failed_precondition)?;
    let original = async {
        let mut stream = tokio::net::UnixStream::connect(path)
            .await
            .map_err(|error| format!("connect pre-Worker Create rendezvous: {error}"))?;
        if scope.action_ended()?
            || !cancellation.is_active()
            || std::time::Instant::now() >= deadline
        {
            return Ok(());
        }
        stream
            .write_all(payload.as_bytes())
            .await
            .map_err(|error| format!("deliver pre-Worker Create identity: {error}"))?;
        stream
            .shutdown()
            .await
            .map_err(|error| format!("close pre-Worker Create write side: {error}"))?;
        if scope.action_ended()? {
            return Ok(());
        }
        scope.record_hit()?;
        eprintln!(
            "{} {}",
            novarocks_observation_markers::TASK_CREATE_BEFORE_WORKER_HELD,
            payload.trim_end()
        );
        let mut release = [0_u8; 1];
        match stream.read(&mut release).await {
            Ok(1) if release == *b"R" => Ok(()),
            Ok(_) => Err("Hold runner disconnected or sent an invalid release".into()),
            Err(error) => Err(format!("Hold runner read failed: {error}")),
        }
    };
    tokio::pin!(original);
    loop {
        if scope
            .action_ended()
            .map_err(tonic::Status::failed_precondition)?
        {
            return Ok(());
        }
        if !cancellation.is_active() || std::time::Instant::now() >= deadline {
            return Err(tonic::Status::failed_precondition(
                "Hold session closed or original deadline elapsed",
            ));
        }
        tokio::select! {
            biased;
            result = &mut original => {
                // Ending this exact action is an independent release author.
                // Plain EOF, cancellation or elapsed time does not prove it.
                if scope.action_ended().map_err(tonic::Status::failed_precondition)? {
                    return Ok(());
                }
                return result.map_err(tonic::Status::failed_precondition);
            },
            _ = cancellation.cancelled() => {},
            _ = tokio::time::sleep_until(tokio::time::Instant::from_std(
                deadline.min(std::time::Instant::now() + std::time::Duration::from_millis(20)),
            )) => {},
        }
    }
}

/// Holds only a runner-armed exact Create before the Worker accepts it.
/// Establishment and status subscription remain ordinary independent paths.
pub fn create_task_before_worker_hold(
    controls: &RpcTestControls,
    identity: TaskIdentity,
    outbound_edges: usize,
) -> Result<(), tonic::Status> {
    {
        let execution = identity.query_execution_id();
        let Some(scope) = controls
            .claim_task(
                QueryLifecycleFaultKind::CreateTaskBeforeWorkerHold,
                identity,
                true,
            )
            .map_err(tonic::Status::failed_precondition)?
        else {
            return Ok(());
        };
        let payload = format!(
            "token={} execution_id={}:{}:{} stage={} task={} backend_index={} process_id={} outbound_edges={}\n",
            scope.token,
            execution.query_id().high(),
            execution.query_id().low(),
            execution.attempt_id().get(),
            identity.stage_id().get(),
            identity.task_id().get(),
            scope.backend_index,
            identity.worker_process_id(),
            outbound_edges,
        );
        let path =
            novarocks_dev_controls::create_before_worker_rendezvous_socket_path(&scope.token)
                .map_err(tonic::Status::failed_precondition)?;
        let deadline = (std::time::Instant::now() + std::time::Duration::from_secs(30))
            .min(scope.cancellation().deadline());
        let mut stream =
            match novarocks_dev_controls::liveness::connect_until(&path, deadline, || {
                !scope.cancellation().is_active() || scope.action_ended().unwrap_or(true)
            }) {
                Ok(stream) => stream,
                Err(error) => {
                    if scope
                        .action_ended()
                        .map_err(tonic::Status::failed_precondition)?
                        || !scope.cancellation().is_active()
                    {
                        return Ok(());
                    }
                    return Err(tonic::Status::failed_precondition(format!(
                        "connect pre-Worker Create rendezvous: {error}"
                    )));
                }
            };
        if scope
            .action_ended()
            .map_err(tonic::Status::failed_precondition)?
            || !scope.cancellation().is_active()
            || std::time::Instant::now() >= deadline
        {
            return Ok(());
        }
        stream
            .set_write_timeout(Some(
                deadline
                    .saturating_duration_since(std::time::Instant::now())
                    .max(std::time::Duration::from_nanos(1)),
            ))
            .map_err(|error| {
                tonic::Status::internal(format!("set pre-Worker Create write deadline: {error}"))
            })?;
        let delivered = stream
            .write_all(payload.as_bytes())
            .and_then(|()| stream.shutdown(Shutdown::Write));
        if scope
            .action_ended()
            .map_err(tonic::Status::failed_precondition)?
        {
            return Ok(());
        }
        delivered.map_err(|error| {
            tonic::Status::internal(format!("deliver pre-Worker Create identity: {error}"))
        })?;
        scope
            .record_hit()
            .map_err(tonic::Status::failed_precondition)?;
        eprintln!(
            "{} {}",
            novarocks_observation_markers::TASK_CREATE_BEFORE_WORKER_HELD,
            payload.trim_end()
        );
        read_release_with_end(&mut stream, &scope.cancellation(), deadline, false, || {
            scope.action_ended()
        })
        .map_err(tonic::Status::failed_precondition)
    }
}

pub fn create_task_ack_dropped(
    controls: &RpcTestControls,
    identity: TaskIdentity,
    outcome: OperationOutcome,
) -> Result<(), tonic::Status> {
    if outcome != OperationOutcome::Accepted {
        return Ok(());
    }
    let execution = identity.query_execution_id();
    let Some(scope) = claim(
        controls,
        QueryLifecycleFaultKind::CreateTaskAckDrop,
        execution,
        identity.worker_process_id(),
    )?
    else {
        return Ok(());
    };
    scope
        .record_hit()
        .map_err(tonic::Status::failed_precondition)?;
    eprintln!(
        "{} execution_id={}:{}:{} stage={} task={} backend_index={} token={}",
        novarocks_observation_markers::TASK_CREATE_ACK_DROPPED,
        execution.query_id().high(),
        execution.query_id().low(),
        execution.attempt_id().get(),
        identity.stage_id().get(),
        identity.task_id().get(),
        scope.backend_index,
        scope.token,
    );
    Err(tonic::Status::deadline_exceeded(
        "runner-owned CreateTask acknowledgement dropped after the task was admitted",
    ))
}

/// What a create answered with a runner-owned rejection reports as its reason.
///
/// It names the fault rather than a protocol condition, for the same reason
/// [`TASK_EXECUTION_FAILURE_DETAIL`] does: this text reaches the client through
/// the attempt's failure, and a message that read like a real refusal would
/// make an injected one indistinguishable from a genuinely refused first
/// creation in a cluster log.
const CREATE_REJECTED_AFTER_APPLY_DETAIL: &str =
    "runner-owned CreateTask rejection answered after the task was admitted";

/// Answers one admitted `CreateTask` with the protocol's first-creation
/// refusal, `InvalidStateOrRequest`.
///
/// The retired protocol's `stage-conflict-after-apply` claimed its fault in
/// `handle_stage_fragments` and rewrote a staged participant's wire outcome to
/// `StageFragmentsRejectedConflict`. `CreateTask` is the task protocol's single
/// per-task admission point, so the claim moves here, and the perturbation is
/// the same one: the answer, not the operation. A create replay is decided by
/// task identity and has no content-conflict verdict to forge, so the verdict
/// forged here is the one a genuine first creation still receives when the
/// backend refuses its body.
///
/// # Why the operation must really have applied
///
/// This is what makes the case it serves impossible to satisfy by accident. The
/// task is admitted and running on this backend, so a coordinator that retried the
/// refusal, or ignored it, would find a working task and the query would
/// return rows. Only a coordinator that treats a refused create as fatal can fail
/// the statement -- which is the fence being asserted.
///
/// The receipt is rewritten into the exact shape a genuine refusal has: a
/// rejection carries no acknowledgement body, so leaving the applied one
/// attached would be a wire value no owner can produce, and the coordinator would
/// refuse it for its shape instead of for its verdict.
pub fn create_task_rejected_after_apply(
    controls: &RpcTestControls,
    identity: TaskIdentity,
    outcome: OperationOutcome,
    encoded: &mut proto::TaskOperationReceipt,
) -> Result<(), tonic::Status> {
    if outcome != OperationOutcome::Accepted {
        return Ok(());
    }
    let execution = identity.query_execution_id();
    let Some(scope) = claim(
        controls,
        QueryLifecycleFaultKind::CreateTaskRejectedAfterApply,
        execution,
        identity.worker_process_id(),
    )?
    else {
        return Ok(());
    };
    scope
        .record_hit()
        .map_err(tonic::Status::failed_precondition)?;
    eprintln!(
        "{} execution_id={}:{}:{} stage={} task={} backend_index={} token={}",
        novarocks_observation_markers::TASK_CREATE_REJECTED_AFTER_APPLY,
        execution.query_id().high(),
        execution.query_id().low(),
        execution.attempt_id().get(),
        identity.stage_id().get(),
        identity.task_id().get(),
        scope.backend_index,
        scope.token,
    );
    encoded.result = Some(proto::task_operation_receipt::Result::Verdict(
        proto::TaskOperationVerdict {
            outcome: proto::TaskOperationOutcome::InvalidStateOrRequest as i32,
            safe_detail: CREATE_REJECTED_AFTER_APPLY_DETAIL.to_owned(),
            safe_field_path: None,
            ack: None,
        },
    ));
    Ok(())
}

/// Makes one admitted `CreateTask` acknowledgement name a different task.
///
/// The successor of the retired `start-digest-corrupt`, which flipped a bit of
/// the `stage_digest` a `StartPreparedQuery` carried so it disagreed with the
/// plan the backend had staged. That fault has no direct expression here: the
/// task protocol has no second operation that commits an already staged plan,
/// and a create request's static plan is interpreted only by the backend that
/// wins that identity's creation, so no request field can be corrupted into
/// disagreeing with a plan the receiver already holds.
///
/// What survives is the identity half of the same fence. `TaskIdentity` is
/// indivisible, and an answer that names another task is refused rather than
/// adopted -- by `decode_create_task_ack` against the request's own identity,
/// and again by `RemoteTask::on_create_ack`. So the forged value is the
/// acknowledgement's task, and only that field: forging the carried status
/// identity as well would move the refusal onto the status cross-check and the
/// case would no longer be about the identity the coordinator asked for.
///
/// Claimed only once the applied acknowledgement is present, so a malformed or
/// refused create leaves the arming for the create that really admitted a task.
pub fn create_task_receipt_foreign_task(
    controls: &RpcTestControls,
    identity: TaskIdentity,
    outcome: OperationOutcome,
    encoded: &mut proto::TaskOperationReceipt,
) -> Result<(), tonic::Status> {
    if outcome != OperationOutcome::Accepted {
        return Ok(());
    }
    let Some(proto::task_operation_receipt::Result::Verdict(verdict)) = encoded.result.as_mut()
    else {
        return Ok(());
    };
    let Some(proto::task_operation_verdict::Ack::CreateTask(ack)) = verdict.ack.as_mut() else {
        return Ok(());
    };
    let Some(wire_identity) = ack.identity.as_mut() else {
        return Ok(());
    };
    let execution = identity.query_execution_id();
    let Some(scope) = claim(
        controls,
        QueryLifecycleFaultKind::CreateTaskReceiptForeignTask,
        execution,
        identity.worker_process_id(),
    )?
    else {
        return Ok(());
    };
    // A task id is nonzero on the wire, so the forgery has to stay a legal
    // identity: a zero would be refused as a malformed field and the case would
    // be asserting the decoder's range check instead of its identity fence.
    let foreign_task_id = wire_identity.task_id.checked_add(1).unwrap_or(1);
    scope
        .record_hit()
        .map_err(tonic::Status::failed_precondition)?;
    eprintln!(
        "{} execution_id={}:{}:{} stage={} task={} foreign_task={foreign_task_id} backend_index={} token={}",
        novarocks_observation_markers::TASK_CREATE_RECEIPT_FOREIGN_TASK,
        execution.query_id().high(),
        execution.query_id().low(),
        execution.attempt_id().get(),
        identity.stage_id().get(),
        identity.task_id().get(),
        scope.backend_index,
        scope.token,
    );
    wire_identity.task_id = foreign_task_id;
    Ok(())
}

/// Makes one delivered task status event name a foreign backend process.
///
/// The successor of the retired `observation-foreign-participant`, which
/// replaced the `ParticipantAttemptRef` of a fragment observation published on
/// the control stream. The surviving observation channel is
/// `SubscribeTaskStatus`; it names no participant of its own, so the forgeable
/// fact is the backend process inside the event's own `TaskIdentity`.
///
/// Claimed at the encode boundary rather than in
/// the Worker-owned pure observation source, which is a process-local snapshot
/// holder with no wire and no identity of its own to misstate: a status
/// published there is the truth this backend holds, and the lie belongs where
/// the frame leaves the process. Both the catch-up frames and the live ones
/// pass through here, so no delivery path escapes the forgery.
///
/// # Why a malformed arming is warned about rather than returned
///
/// The caller is a stream body, so the only error it could report would tear
/// the subscription down -- which is a different perturbation entirely, and one
/// `task_status_subscription_dropped` already owns. A fault that cannot be
/// claimed must not silently become that other fault.
pub fn task_status_foreign_process(
    controls: &RpcTestControls,
    identity: TaskIdentity,
    encoded: &mut proto::TaskStatusStreamEvent,
) {
    // The frame's own identity is located before the arming is claimed, so a
    // frame this fault could not have forged leaves the token for the next one
    // instead of consuming it invisibly.
    if wire_status_identity(encoded).is_none() {
        return;
    }
    let execution = identity.query_execution_id();
    let scope = match claim_by_detail(
        controls,
        QueryLifecycleFaultKind::TaskStatusForeignProcess,
        execution,
        identity.worker_process_id(),
    ) {
        Ok(Some(scope)) => scope,
        Ok(None) => return,
        Err(detail) => {
            tracing::warn!(
                task = %identity,
                detail,
                "runner-owned foreign task status process fault could not be claimed"
            );
            return;
        }
    };
    let foreign = WorkerProcessId::try_from_uuid(uuid::Uuid::now_v7())
        .expect("fresh UUIDv7 is a valid WorkerProcessId");
    if let Err(error) = scope.record_hit() {
        tracing::warn!(%error,"record Fault hit failed");
        return;
    }
    eprintln!(
        "{} execution_id={}:{}:{} stage={} task={} backend={} foreign_backend={foreign} backend_index={} token={}",
        novarocks_observation_markers::TASK_STATUS_FOREIGN_PROCESS,
        execution.query_id().high(),
        execution.query_id().low(),
        execution.attempt_id().get(),
        identity.stage_id().get(),
        identity.task_id().get(),
        identity.worker_process_id(),
        scope.backend_index,
        scope.token,
    );
    if let Some(wire_identity) = wire_status_identity(encoded) {
        wire_identity.worker_process_id = Some(proto::WorkerProcessId {
            value: foreign.to_bytes().to_vec(),
        });
    }
}

/// The identity of whichever status event body this frame carries.
fn wire_status_identity(
    encoded: &mut proto::TaskStatusStreamEvent,
) -> Option<&mut proto::TaskIdentity> {
    match encoded.event.as_mut()? {
        proto::task_status_stream_event::Event::TaskStatus(status) => status.identity.as_mut(),
        proto::task_status_stream_event::Event::FinalCounters(counters) => {
            counters.identity.as_mut()
        }
        proto::task_status_stream_event::Event::CatchUpComplete(_)
        | proto::task_status_stream_event::Event::Bookmark(_) => None,
    }
}

/// Corrupts the contract digest of one terminal logical feedback publication.
///
/// The retired protocol claimed this fault inside its control-stream
/// `WorkerCoordinatorFeedbackSink`. The cutover moved the feedback carrier onto
/// the task substrate, so the claim has to move with it -- otherwise the fault
/// is armed, nothing consumes it, the query succeeds untouched, and the case
/// asserting the fail-closed rejection waits out its whole budget for a
/// perturbation that no longer has a producer.
///
/// The digest is the coordinator's fence: `admit_terminal` refuses a publication
/// whose digest is not the contract it declared. Corrupting it therefore has
/// to fail the query closed rather than prune on a domain nobody declared.
pub fn corrupt_feedback_contract_digest(controls: &RpcTestControls, carrier: TaskIdentity) -> bool {
    claim_feedback_perturbation(
        controls,
        QueryLifecycleFaultKind::RuntimeFilterFeedbackContractDigestCorrupt,
        novarocks_observation_markers::TASK_RUNTIME_FILTER_FEEDBACK_CONTRACT_DIGEST_CORRUPT,
        carrier,
    )
}

/// Forces one channel's terminal outcome to report no usable domain.
///
/// Moved from the retired sink for the same reason as the digest fault. This
/// one is the fail-*open* half of the pair: an unavailable channel is a
/// statement the coordinator admits, and the split source then enumerates
/// unpruned. Correctness may not move; only the pruning optimization may.
pub fn force_feedback_unavailable(controls: &RpcTestControls, carrier: TaskIdentity) -> bool {
    claim_feedback_perturbation(
        controls,
        QueryLifecycleFaultKind::RuntimeFilterFeedbackUnavailable,
        novarocks_observation_markers::TASK_RUNTIME_FILTER_FEEDBACK_UNAVAILABLE,
        carrier,
    )
}

/// Makes one publication claim it belongs to another attempt of this query.
///
/// This is the task carrier's whole forgeable share of the retired
/// `runtime-filter-feedback-foreign-participant` fault, and the rename is not
/// cosmetic. That fault replaced the publisher's `ParticipantAttemptRef` on
/// the wire, because the control stream *named* its publisher and the coordinator
/// then checked the name against the authenticated process. The task carrier
/// names no publisher at all: `RuntimeFilterEnvelope` has no participant
/// field the coordinator reads, and `DynamicFilterFeedbackPump` derives the
/// publisher from the `TaskIdentity` it fetched from. A backend cannot claim
/// another process's publisher slot because the claim never travels, so that
/// injection has no expression here and inventing one would assert a threat
/// the carrier structurally does not have.
///
/// What a backend *can* still misstate is which attempt the publication
/// belongs to, and the deployment epoch is exactly that fact. The fence it
/// meets is the first check in `admit_terminal`, ahead of the pruning winner,
/// so the query must fail closed with the winner untouched.
pub fn forge_feedback_foreign_attempt(controls: &RpcTestControls, carrier: TaskIdentity) -> bool {
    claim_feedback_perturbation(
        controls,
        QueryLifecycleFaultKind::RuntimeFilterFeedbackForeignAttempt,
        novarocks_observation_markers::TASK_RUNTIME_FILTER_FEEDBACK_FOREIGN_ATTEMPT,
        carrier,
    )
}

/// The claim the three feedback perturbations share.
///
/// It is process-scoped like every other task-protocol fault: the carrier that
/// publishes is the backend the coordinator reads this domain from, so there is
/// no third party whose arming this could consume. A malformed arming is
/// reported rather than silently read as "not armed" -- a publication may not
/// fail because a test file was wrong, but a fault that never fires must not
/// look like one that did not reproduce.
fn claim_feedback_perturbation(
    controls: &RpcTestControls,
    kind: QueryLifecycleFaultKind,
    marker: &str,
    carrier: TaskIdentity,
) -> bool {
    let execution = carrier.query_execution_id();
    let scope = match claim_by_detail(controls, kind, execution, carrier.worker_process_id()) {
        Ok(Some(scope)) => scope,
        Ok(None) => return false,
        Err(detail) => {
            tracing::warn!(
                kind = kind.file_stem(),
                task = %carrier,
                detail,
                "runner-owned runtime filter feedback fault could not be claimed"
            );
            return false;
        }
    };
    if let Err(error) = scope.record_hit() {
        tracing::warn!(%error,"record Fault hit failed");
        return false;
    }
    eprintln!(
        "{marker} execution_id={}:{}:{} stage={} task={} backend_index={} token={}",
        execution.query_id().high(),
        execution.query_id().low(),
        execution.attempt_id().get(),
        carrier.stage_id().get(),
        carrier.task_id().get(),
        scope.backend_index,
        scope.token,
    );
    true
}

/// Drops one established `SubscribeTaskStatus` stream.
///
/// Reported as `Ok(true)`, not as an error: the subscription really was
/// established, so the drop belongs to the stream body rather than to the call
/// that opened it. Nothing was consumed — the per-task cursors are read-only —
/// so the coordinator's resubscription sees exactly what this stream would have
/// carried.
pub fn task_status_subscription_dropped(
    controls: &RpcTestControls,
    participation: ParticipationRef,
) -> Result<bool, tonic::Status> {
    let execution = participation.query_execution_id();
    let Some(scope) = claim(
        controls,
        QueryLifecycleFaultKind::TaskStatusSubscriptionDrop,
        execution,
        participation.worker_process_id(),
    )?
    else {
        return Ok(false);
    };
    scope
        .record_hit()
        .map_err(tonic::Status::failed_precondition)?;
    eprintln!(
        "{} execution_id={}:{}:{} backend_index={} token={}",
        novarocks_observation_markers::TASK_STATUS_SUBSCRIPTION_DROPPED,
        execution.query_id().high(),
        execution.query_id().low(),
        execution.attempt_id().get(),
        scope.backend_index,
        scope.token,
    );
    Ok(true)
}

fn drop_participation_ack(
    controls: &RpcTestControls,
    kind: QueryLifecycleFaultKind,
    marker: &str,
    detail: &'static str,
    participation: ParticipationRef,
) -> Result<(), tonic::Status> {
    let execution = participation.query_execution_id();
    let Some(scope) = claim(controls, kind, execution, participation.worker_process_id())? else {
        return Ok(());
    };
    scope
        .record_hit()
        .map_err(tonic::Status::failed_precondition)?;
    eprintln!(
        "{marker} execution_id={}:{}:{} backend_index={} token={}",
        execution.query_id().high(),
        execution.query_id().low(),
        execution.attempt_id().get(),
        scope.backend_index,
        scope.token,
    );
    Err(tonic::Status::deadline_exceeded(detail))
}

fn match_persistent(
    controls: &RpcTestControls,
    kind: QueryLifecycleFaultKind,
    execution_id: QueryExecutionId,
    process_id: WorkerProcessId,
) -> Result<Option<RpcFaultClaim>, tonic::Status> {
    controls
        .claim(kind, execution_id, process_id, true)
        .map_err(tonic::Status::failed_precondition)
}
fn claim(
    controls: &RpcTestControls,
    kind: QueryLifecycleFaultKind,
    execution_id: QueryExecutionId,
    process_id: WorkerProcessId,
) -> Result<Option<RpcFaultClaim>, tonic::Status> {
    controls
        .claim(kind, execution_id, process_id, false)
        .map_err(tonic::Status::failed_precondition)
}
fn claim_by_detail(
    controls: &RpcTestControls,
    kind: QueryLifecycleFaultKind,
    execution_id: QueryExecutionId,
    process_id: WorkerProcessId,
) -> Result<Option<RpcFaultClaim>, String> {
    controls.claim(kind, execution_id, process_id, false)
}

// Only the nominated replay receives this wrapper. A real preparation still
// consumes its original assignment and cannot produce a disposal witness.
use novarocks_execution::runtime::task_control::TaskExecutionControl;
use novarocks_execution_types::creation::{CreationContent, TaskCreationInput};

#[derive(Debug)]
struct UnusedAssignment {
    original: Option<Box<dyn CreationContent>>,
    live: std::sync::Arc<TaskExecutionControl>,
    claim: crate::test_controls::RpcHoldClaim,
}

pub(crate) fn observe_unused_create(
    input: TaskCreationInput,
    live: std::sync::Arc<TaskExecutionControl>,
    claim: crate::test_controls::RpcHoldClaim,
) -> TaskCreationInput {
    let (fragment, original) = input.into_parts();
    TaskCreationInput::new(
        fragment,
        Box::new(UnusedAssignment {
            original: Some(original),
            live,
            claim,
        }),
    )
}

impl CreationContent for UnusedAssignment {
    fn encoded_len(&self) -> usize {
        self.original
            .as_ref()
            .expect("original assignment")
            .encoded_len()
    }
    fn retained_bytes(&self) -> usize {
        self.original
            .as_ref()
            .expect("original assignment")
            .retained_bytes()
            .saturating_add(std::mem::size_of::<Self>())
    }
    fn into_stored(mut self: Box<Self>) -> Box<dyn std::any::Any + Send> {
        self.original
            .take()
            .expect("original assignment")
            .into_stored()
    }
}

impl UnusedAssignment {
    fn observe_stop(&mut self) -> Result<(), String> {
        let cancellation = self.claim.cancellation();
        let path = novarocks_dev_controls::registry_hold_socket_path(&self.claim.token)?;
        let deadline = cancellation
            .deadline()
            .min(std::time::Instant::now() + std::time::Duration::from_secs(30));
        let mut stream = novarocks_dev_controls::liveness::connect_until(&path, deadline, || {
            !cancellation.is_active()
        })
        .map_err(|error| error.to_string())?;
        stream
            .set_write_timeout(Some(std::time::Duration::from_secs(1)))
            .map_err(|e| e.to_string())?;
        if self.live.is_stopped() {
            return Err("Task stopped before disposal".into());
        }
        self.claim.record_hit()?;
        stream
            .write_all(self.claim.token.as_bytes())
            .map_err(|e| e.to_string())?;
        // Report the actual waiter's signal, without waiting for arbitrary
        // observer code queued behind this same physical worker.
        let mut stopped = false;
        stream
            .set_read_timeout(Some(std::time::Duration::from_millis(20)))
            .map_err(|e| e.to_string())?;
        while cancellation.is_active() && std::time::Instant::now() < deadline {
            if !stopped && self.live.is_stopped() {
                stream.write_all(b"S").map_err(|e| e.to_string())?;
                stopped = true;
            }
            let mut command = [0];
            match stream.read(&mut command) {
                Ok(1) if command == *b"R" => {
                    drop(self.original.take());
                    stream.write_all(b"D").map_err(|e| e.to_string())?;
                    return Ok(());
                }
                Ok(_) => return Err("disposal rendezvous closed".into()),
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::TimedOut
                            | std::io::ErrorKind::WouldBlock
                            | std::io::ErrorKind::Interrupted
                    ) => {}
                Err(e) => return Err(e.to_string()),
            }
        }
        Ok(())
    }
}

impl Drop for UnusedAssignment {
    fn drop(&mut self) {
        if self.original.is_some()
            && let Err(error) = self.observe_stop()
        {
            tracing::error!(%error, "Unused Create observation failed");
        }
    }
}

/// Parks one exact accepted preparation at its RPC host boundary. The
/// Worker already owns the queued/running position and backing charge; no
/// registry lock or RPC ingress permit is held by this rendezvous.
pub fn hold_rpc_task_preparation(
    controls: &RpcTestControls,
    identity: TaskIdentity,
) -> Result<(), String> {
    let Some(mut claim) = controls.claim_preparation_hold(identity)? else {
        return Ok(());
    };
    let path = novarocks_dev_controls::registry_hold_socket_path(&claim.token)?;
    let execution = identity.query_execution_id();
    let marker = format!(
        "NTP1 {} {} {} {} {} {} {}\n",
        identity.worker_process_id(),
        execution.query_id().high(),
        execution.query_id().low(),
        execution.attempt_id().get(),
        identity.stage_id().get(),
        identity.task_id().get(),
        claim.token
    );
    let deadline = claim.cancellation().deadline();
    hold_socket(&path, marker.as_bytes(), &mut claim, deadline)
}

/// Holds a real typed reader's original asynchronous close. Ending the exact
/// nominated action releases its owner without altering the provider result.
pub(crate) fn connector_reader_close_hold(
    controls: std::sync::Arc<RpcTestControls>,
    identity: TaskIdentity,
) -> novarocks_worker::typed_connector_runtime::ReaderCloseHold {
    std::sync::Arc::new(move |plan_node, split_sequence| {
        let controls = std::sync::Arc::clone(&controls);
        Box::pin(async move {
            hold_connector_reader_close(&controls, identity, plan_node, split_sequence)
                .await
                .map_err(|detail| {
                    novarocks_connector_types::ConnectorError::new(
                        novarocks_connector_types::ConnectorErrorKind::Internal,
                        detail,
                    )
                })
        })
    })
}

async fn hold_connector_reader_close(
    controls: &RpcTestControls,
    identity: TaskIdentity,
    plan_node: i32,
    split_sequence: u64,
) -> Result<(), String> {
    let Some(claim) = controls.claim_task(
        QueryLifecycleFaultKind::ConnectorReadReaderCloseHold,
        identity,
        false,
    )?
    else {
        return Ok(());
    };
    claim.record_hit()?;
    let execution = identity.query_execution_id();
    eprintln!(
        "{} backend={} execution_id={}:{}:{} plan_node={plan_node} split_sequence={split_sequence} stage={} task={} token={}",
        novarocks_observation_markers::CONNECTOR_READER_CLOSE_HELD,
        identity.worker_process_id(),
        execution.query_id().high(),
        execution.query_id().low(),
        execution.attempt_id().get(),
        identity.stage_id().get(),
        identity.task_id().get(),
        claim.token,
    );
    claim.wait_for_action_end().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_controls::tests::{bind_fixture, controlled, end_fixture, participation, task};
    use std::os::unix::net::UnixListener;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    async fn receive_async_create(
        listener: &tokio::net::UnixListener,
    ) -> (tokio::net::UnixStream, String) {
        use tokio::io::AsyncReadExt;
        let (mut peer, _) = listener.accept().await.unwrap();
        let mut payload = String::new();
        peer.read_to_string(&mut payload).await.unwrap();
        (peer, payload)
    }

    #[tokio::test]
    async fn original_connector_reader_close_waits_for_the_exact_action_end() {
        let kind = QueryLifecycleFaultKind::ConnectorReadReaderCloseHold;
        let fixture = controlled(kind.as_str());
        let binding = bind_fixture(&fixture, kind);
        let selected = task(&fixture, 2);
        let held = hold_connector_reader_close(&fixture.controls, selected, 5, 7);
        tokio::pin!(held);
        assert!(futures::poll!(held.as_mut()).is_pending());
        hold_connector_reader_close(&fixture.controls, task(&fixture, 3), 5, 7)
            .await
            .unwrap();
        hold_connector_reader_close(&fixture.controls, selected, 5, 8)
            .await
            .unwrap();
        assert!(futures::poll!(held.as_mut()).is_pending());
        end_fixture(&fixture, kind, &binding);
        tokio::time::timeout(Duration::from_secs(2), held)
            .await
            .expect("the original action end releases the held reader")
            .unwrap();
    }

    #[tokio::test]
    async fn async_create_hold_retains_exact_task_and_edges_until_original_release() {
        use tokio::io::AsyncWriteExt;
        let kind = QueryLifecycleFaultKind::CreateTaskBeforeWorkerHold;
        let fixture = controlled(kind.as_str());
        let binding = bind_fixture(&fixture, kind);
        let identity = task(&fixture, 2);
        let path =
            novarocks_dev_controls::create_before_worker_rendezvous_socket_path(&fixture.token)
                .unwrap();
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let held = create_task_before_worker_hold_async(
            &fixture.controls,
            identity,
            3,
            Instant::now() + Duration::from_secs(3),
        );
        tokio::pin!(held);
        let (mut peer, payload) = tokio::select! {
            peer = receive_async_create(&listener) => peer,
            result = &mut held => panic!("Create left before its original identity handoff: {result:?}"),
        };
        let execution = identity.query_execution_id();
        assert_eq!(
            payload,
            format!(
                "token={} execution_id={}:{}:{} stage={} task={} backend_index=0 process_id={} outbound_edges=3\n",
                fixture.token,
                execution.query_id().high(),
                execution.query_id().low(),
                execution.attempt_id().get(),
                identity.stage_id().get(),
                identity.task_id().get(),
                identity.worker_process_id(),
            )
        );
        std::future::poll_fn(|cx| match std::future::Future::poll(held.as_mut(), cx) {
            std::task::Poll::Pending => std::task::Poll::Ready(()),
            std::task::Poll::Ready(result) => panic!("Create left before R: {result:?}"),
        })
        .await;
        // This same executor remains available while its original RPC is parked.
        tokio::task::yield_now().await;
        peer.write_all(b"R").await.unwrap();
        held.await.unwrap();
        assert!(fixture.role.scope().is_active());
        assert_eq!(
            fixture
                .role
                .scope()
                .observations()
                .iter()
                .filter(|e| e.event == "hit")
                .count(),
            1
        );
        end_fixture(&fixture, kind, &binding);
        drop(peer);
        drop(listener);
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn async_create_hold_plain_eof_is_failure_but_exact_action_end_releases() {
        for ended in [false, true] {
            let kind = QueryLifecycleFaultKind::CreateTaskBeforeWorkerHold;
            let fixture = controlled(kind.as_str());
            let binding = bind_fixture(&fixture, kind);
            let path =
                novarocks_dev_controls::create_before_worker_rendezvous_socket_path(&fixture.token)
                    .unwrap();
            let listener = tokio::net::UnixListener::bind(&path).unwrap();
            let held = create_task_before_worker_hold_async(
                &fixture.controls,
                task(&fixture, 2),
                1,
                Instant::now() + Duration::from_secs(3),
            );
            tokio::pin!(held);
            let (peer, _) = tokio::select! {
                peer = receive_async_create(&listener) => peer,
                result = &mut held => panic!("Create left before its runner accepted: {result:?}"),
            };
            if ended {
                end_fixture(&fixture, kind, &binding);
            }
            // End releases while the actual peer is still open. Otherwise EOF
            // must stay a failure and cannot impersonate the explicit R byte.
            let result = if ended {
                held.await
            } else {
                drop(peer);
                held.await
            };
            if ended {
                result.unwrap();
            } else {
                assert_eq!(result.unwrap_err().code(), tonic::Code::FailedPrecondition);
                end_fixture(&fixture, kind, &binding);
            }
            assert!(fixture.role.scope().is_active());
            drop(listener);
            std::fs::remove_file(path).unwrap();
        }
    }

    #[tokio::test]
    async fn async_create_hold_drop_keeps_original_action_until_ended_replay() {
        let kind = QueryLifecycleFaultKind::CreateTaskBeforeWorkerHold;
        let fixture = controlled(kind.as_str());
        let binding = bind_fixture(&fixture, kind);
        let path =
            novarocks_dev_controls::create_before_worker_rendezvous_socket_path(&fixture.token)
                .unwrap();
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut original = Box::pin(create_task_before_worker_hold_async(
            &fixture.controls,
            task(&fixture, 2),
            1,
            deadline,
        ));
        let (peer, _) = tokio::select! {
            peer = receive_async_create(&listener) => peer,
            result = &mut original => panic!("Create left before original handoff: {result:?}"),
        };
        drop(original);
        assert!(
            !fixture
                .controls
                .claim_task(kind, task(&fixture, 2), true)
                .unwrap()
                .unwrap()
                .action_ended()
                .unwrap()
        );
        end_fixture(&fixture, kind, &binding);
        drop(peer);
        drop(listener);
        std::fs::remove_file(path).unwrap();
        create_task_before_worker_hold_async(&fixture.controls, task(&fixture, 2), 1, deadline)
            .await
            .unwrap();
        assert!(fixture.role.scope().is_active());
        assert_eq!(
            fixture
                .role
                .scope()
                .observations()
                .iter()
                .filter(|e| e.event == "hit")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn async_create_hold_obeys_original_request_deadline_and_role_close() {
        for close_role in [false, true] {
            let kind = QueryLifecycleFaultKind::CreateTaskBeforeWorkerHold;
            let mut fixture = controlled(kind.as_str());
            let binding = bind_fixture(&fixture, kind);
            let path =
                novarocks_dev_controls::create_before_worker_rendezvous_socket_path(&fixture.token)
                    .unwrap();
            let listener = tokio::net::UnixListener::bind(&path).unwrap();
            let deadline = Instant::now()
                + if close_role {
                    Duration::from_secs(3)
                } else {
                    Duration::from_millis(100)
                };
            let held = create_task_before_worker_hold_async(
                &fixture.controls,
                task(&fixture, 2),
                1,
                deadline,
            );
            tokio::pin!(held);
            let (peer, _) = tokio::select! {
                peer = receive_async_create(&listener) => peer,
                result = &mut held => panic!("Create left before its original handoff: {result:?}"),
            };
            if close_role {
                fixture.runner.end_and_join().unwrap();
            }
            let error = held.await.unwrap_err();
            assert_eq!(error.code(), tonic::Code::FailedPrecondition);
            if !close_role {
                assert!(Instant::now() >= deadline);
                assert!(fixture.role.scope().is_active());
                end_fixture(&fixture, kind, &binding);
            }
            drop(peer);
            drop(listener);
            std::fs::remove_file(path).unwrap();
        }
    }

    #[test]
    fn root_start_action_is_left_unclaimed_by_ordinary_tasks_and_claimed_once_by_root() {
        let kind = QueryLifecycleFaultKind::RootTaskExecutionFailureBeforeData;
        let fixture = controlled(kind.as_str());
        bind_fixture(&fixture, kind);
        let identity = task(&fixture, 1);
        assert!(
            task_execution_failure_injected(&fixture.controls, identity, false)
                .unwrap()
                .is_none()
        );
        assert!(
            task_execution_failure_injected(&fixture.controls, identity, true)
                .unwrap()
                .is_some()
        );
        assert!(
            task_execution_failure_injected(&fixture.controls, identity, true)
                .unwrap()
                .is_none()
        );
        // Claiming is not Task acceptance, nor evidence that the failure ran.
        assert!(
            fixture
                .role
                .scope()
                .observations()
                .iter()
                .all(|event| event.event != "hit")
        );
    }

    fn accept_marker(listener: &UnixListener) -> UnixStream {
        listener.set_nonblocking(true).unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            match listener.accept() {
                Ok((stream, _)) => {
                    stream
                        .set_read_timeout(Some(Duration::from_secs(3)))
                        .unwrap();
                    return stream;
                }
                Err(error)
                    if error.kind() == std::io::ErrorKind::WouldBlock
                        && Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(2))
                }
                Err(error) => panic!("Hold did not enter: {error}"),
            }
        }
    }
    #[test]
    fn late_create_bypasses_only_exact_ended_injection_with_role_still_active() {
        let kind = QueryLifecycleFaultKind::CreateTaskBeforeWorkerHold;
        let fixture = controlled(kind.as_str());
        let binding = bind_fixture(&fixture, kind);
        // No listener: an ordinary, unended controlled hold must fail.
        assert!(create_task_before_worker_hold(&fixture.controls, task(&fixture, 1), 1).is_err());
        end_fixture(&fixture, kind, &binding);
        assert!(create_task_before_worker_hold(&fixture.controls, task(&fixture, 2), 1).is_ok());
        assert!(fixture.role.scope().is_active());
        assert!(
            fixture
                .role
                .scope()
                .observations()
                .iter()
                .all(|event| event.event != "hit")
        );
    }
    #[test]
    fn exact_end_unparks_read_but_eof_alone_preserves_failure() {
        let kind = QueryLifecycleFaultKind::CreateTaskBeforeWorkerHold;
        let fixture = controlled(kind.as_str());
        let binding = bind_fixture(&fixture, kind);
        let claim = fixture
            .controls
            .claim(kind, fixture.execution, fixture.process, true)
            .unwrap()
            .unwrap();
        let (mut client, peer) = UnixStream::pair().unwrap();
        drop(peer);
        assert!(
            read_release_with_end(
                &mut client,
                &claim.cancellation(),
                claim.cancellation().deadline(),
                false,
                || claim.action_ended()
            )
            .is_err()
        );
        let (mut client, _peer) = UnixStream::pair().unwrap();
        let worker = std::thread::spawn(move || {
            read_release_with_end(
                &mut client,
                &claim.cancellation(),
                claim.cancellation().deadline(),
                false,
                || claim.action_ended(),
            )
        });
        end_fixture(&fixture, kind, &binding);
        worker.join().unwrap().unwrap();
        assert!(fixture.role.scope().is_active());
    }
    #[test]
    fn rpc_ordinary_hold_unblocks_when_runner_disconnects() {
        let mut fixture = controlled("ingress-hold");
        // Keep the declared finite target token: socket namespace is private
        // to the attempted action rather than a process-global registry.
        let claim = fixture
            .controls
            .claim_participation_hold(
                "ingress-hold",
                participation(&fixture),
                Some(&fixture.token),
            )
            .unwrap()
            .unwrap();
        let path = novarocks_dev_controls::rpc_ingress_hold_socket_path(&claim.token).unwrap();
        let listener = UnixListener::bind(&path).unwrap();
        let worker = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(hold_rpc_ingress_ordinary_request(
                    claim,
                    Instant::now() + Duration::from_secs(5),
                ))
        });
        let mut stream = accept_marker(&listener);
        let mut marker = String::new();
        stream.read_to_string(&mut marker).unwrap();
        assert!(marker.contains(&fixture.process.to_string()));
        fixture.runner.end_and_join().unwrap();
        assert!(
            worker.join().unwrap().is_err(),
            "domain hold really returned after liveness EOF"
        );
        assert_eq!(
            fixture
                .role
                .scope()
                .observations()
                .iter()
                .filter(|event| event.event == "hit")
                .count(),
            1
        );
        drop(stream);
        drop(listener);
        std::fs::remove_file(path).unwrap();
    }
    #[test]
    fn preparation_hold_unblocks_on_session_end_and_the_actual_worker_is_joined() {
        let mut fixture = controlled("preparation-hold");
        let path = novarocks_dev_controls::registry_hold_socket_path(&fixture.token).unwrap();
        let listener = UnixListener::bind(&path).unwrap();
        let identity = task(&fixture, 2);
        let controls = Arc::clone(&fixture.controls);
        let worker = std::thread::spawn(move || hold_rpc_task_preparation(&controls, identity));
        let mut stream = accept_marker(&listener);
        let mut marker = String::new();
        stream.read_to_string(&mut marker).unwrap();
        assert!(marker.starts_with("NTP1 "));
        fixture.runner.end_and_join().unwrap();
        assert!(worker.join().unwrap().is_err());
        drop(stream);
        drop(listener);
        std::fs::remove_file(path).unwrap();
    }
    #[test]
    fn restart_after_establish_hold_is_exact_and_released_with_its_establish() {
        let fixture = controlled("restart-after-participation-creation-header");
        let kind = QueryLifecycleFaultKind::RestartAfterParticipationCreationHeader;
        novarocks_dev_controls::target_binding::StatementExecutionBinding::new(
            "rpc-tests".into(),
            fixture.token.clone(),
            0,
            fixture.process,
            fixture.execution,
        )
        .unwrap()
        .write_private(&crate::test_controls::fault_binding_path(
            fixture.directory.path(),
            kind,
            0,
            &fixture.token,
        ))
        .unwrap();
        let exact = participation(&fixture);
        let other = ParticipationRef::new(
            fixture.execution,
            fixture.coordinator,
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        arm_restart_after_establish_participation(&fixture.controls, exact).unwrap();
        assert!(restart_after_establish_participation_holds_task_creation(
            &fixture.controls,
            exact
        ));
        assert!(!restart_after_establish_participation_holds_task_creation(
            &fixture.controls,
            other
        ));
        fixture.controls.disarm_restart(exact);
        assert!(!restart_after_establish_participation_holds_task_creation(
            &fixture.controls,
            exact
        ));
    }

    #[tokio::test]
    async fn async_restart_holds_applied_replay_and_creation_until_the_original_action_ends() {
        use tokio::io::AsyncReadExt;
        let fixture = controlled("restart-after-participation-creation-header");
        let kind = QueryLifecycleFaultKind::RestartAfterParticipationCreationHeader;
        let binding = bind_fixture(&fixture, kind);
        let exact = participation(&fixture);
        arm_restart_after_establish_participation(&fixture.controls, exact).unwrap();
        let deadline = fixture
            .controls
            .restart_claim(exact)
            .unwrap()
            .cancellation()
            .deadline();
        let path =
            novarocks_dev_controls::restart_after_establish_rendezvous_socket_path(&fixture.token)
                .unwrap();
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let accepted = restart_after_establish_participation_async(
            &fixture.controls,
            exact,
            OperationOutcome::Accepted,
            deadline,
        );
        let replay = restart_after_establish_participation_async(
            &fixture.controls,
            exact,
            OperationOutcome::Idempotent,
            deadline,
        );
        tokio::pin!(accepted, replay);
        let peers = async {
            let (mut first, _) = listener.accept().await.unwrap();
            let mut first_token = Vec::new();
            first.read_to_end(&mut first_token).await.unwrap();
            let (mut second, _) = listener.accept().await.unwrap();
            let mut second_token = Vec::new();
            second.read_to_end(&mut second_token).await.unwrap();
            assert_eq!(first_token, fixture.token.as_bytes());
            assert_eq!(second_token, fixture.token.as_bytes());
            (first, second)
        };
        let peers = tokio::select! {
            peers = peers => peers,
            result = &mut accepted => panic!("applied establish answered before runner release: {result:?}"),
            result = &mut replay => panic!("idempotent replay answered before runner release: {result:?}"),
        };
        let creation = wait_for_restart_after_establish_participation_async(
            &fixture.controls,
            exact,
            deadline,
        );
        tokio::pin!(creation);
        std::future::poll_fn(
            |cx| match std::future::Future::poll(creation.as_mut(), cx) {
                std::task::Poll::Pending => std::task::Poll::Ready(()),
                std::task::Poll::Ready(result) => {
                    panic!("creation passed the held exact participation: {result:?}")
                }
            },
        )
        .await;
        let foreign = ParticipationRef::new(
            fixture.execution,
            fixture.coordinator,
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        wait_for_restart_after_establish_participation_async(&fixture.controls, foreign, deadline)
            .await
            .unwrap();
        end_fixture(&fixture, kind, &binding);
        drop(peers);
        let (accepted, replay, creation) = tokio::join!(accepted, replay, creation);
        accepted.unwrap();
        replay.unwrap();
        creation.unwrap();
        assert!(fixture.role.scope().is_active());
        assert!(!restart_after_establish_participation_holds_task_creation(
            &fixture.controls,
            exact
        ));
        assert_eq!(
            fixture
                .role
                .scope()
                .observations()
                .iter()
                .filter(|event| event.event == "hit")
                .count(),
            1
        );
        drop(listener);
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn async_restart_unapplied_establish_disarms_without_claiming_a_hit() {
        let fixture = controlled("restart-after-participation-creation-header");
        bind_fixture(
            &fixture,
            QueryLifecycleFaultKind::RestartAfterParticipationCreationHeader,
        );
        let exact = participation(&fixture);
        arm_restart_after_establish_participation(&fixture.controls, exact).unwrap();
        let deadline = fixture
            .controls
            .restart_claim(exact)
            .unwrap()
            .cancellation()
            .deadline();
        restart_after_establish_participation_async(
            &fixture.controls,
            exact,
            OperationOutcome::NotReady,
            deadline,
        )
        .await
        .unwrap();
        assert!(!restart_after_establish_participation_holds_task_creation(
            &fixture.controls,
            exact
        ));
        assert!(
            fixture
                .role
                .scope()
                .observations()
                .iter()
                .all(|event| event.event != "hit")
        );
    }

    #[tokio::test]
    async fn async_restart_role_close_returns_the_original_socket_wait_without_peer_eof() {
        use tokio::io::AsyncReadExt;
        let mut fixture = controlled("restart-after-participation-creation-header");
        bind_fixture(
            &fixture,
            QueryLifecycleFaultKind::RestartAfterParticipationCreationHeader,
        );
        let exact = participation(&fixture);
        arm_restart_after_establish_participation(&fixture.controls, exact).unwrap();
        let deadline = fixture
            .controls
            .restart_claim(exact)
            .unwrap()
            .cancellation()
            .deadline();
        let path =
            novarocks_dev_controls::restart_after_establish_rendezvous_socket_path(&fixture.token)
                .unwrap();
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let held = restart_after_establish_participation_async(
            &fixture.controls,
            exact,
            OperationOutcome::Accepted,
            deadline,
        );
        tokio::pin!(held);
        let mut peer = tokio::select! {
            peer = listener.accept() => peer.unwrap().0,
            result = &mut held => panic!("establish answered before its runner accepted: {result:?}"),
        };
        let mut token = Vec::new();
        tokio::select! {
            result = peer.read_to_end(&mut token) => { result.unwrap(); },
            result = &mut held => panic!("establish answered before its token handoff: {result:?}"),
        }
        assert_eq!(token, fixture.token.as_bytes());
        fixture.runner.end_and_join().unwrap();
        let error = held.await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(!restart_after_establish_participation_holds_task_creation(
            &fixture.controls,
            exact
        ));
        drop(peer);
        drop(listener);
        std::fs::remove_file(path).unwrap();
    }
    #[tokio::test]
    async fn async_restart_dropped_original_does_not_reenter_the_ended_action_on_replay() {
        use tokio::io::AsyncReadExt;
        let mut fixture = controlled("restart-after-participation-creation-header");
        let kind = QueryLifecycleFaultKind::RestartAfterParticipationCreationHeader;
        let binding = bind_fixture(&fixture, kind);
        let exact = participation(&fixture);
        arm_restart_after_establish_participation(&fixture.controls, exact).unwrap();
        let deadline = fixture
            .controls
            .restart_claim(exact)
            .unwrap()
            .cancellation()
            .deadline();
        let path =
            novarocks_dev_controls::restart_after_establish_rendezvous_socket_path(&fixture.token)
                .unwrap();
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let mut original = Box::pin(restart_after_establish_participation_async(
            &fixture.controls,
            exact,
            OperationOutcome::Accepted,
            deadline,
        ));
        let mut peer = tokio::select! {
            peer = listener.accept() => peer.unwrap().0,
            result = &mut original => panic!("original establish answered before runner accepted: {result:?}"),
        };
        let mut token = Vec::new();
        tokio::select! {
            result = peer.read_to_end(&mut token) => { result.unwrap(); },
            result = &mut original => panic!("original establish answered before its token handoff: {result:?}"),
        }
        assert_eq!(token, fixture.token.as_bytes());
        drop(original);
        assert!(
            restart_after_establish_participation_holds_task_creation(&fixture.controls, exact),
            "caller cancellation cannot retire the original finite action"
        );
        end_fixture(&fixture, kind, &binding);
        assert!(fixture.role.scope().is_active());
        drop(peer);
        drop(listener);
        std::fs::remove_file(path).unwrap();
        let replay = restart_after_establish_participation_async(
            &fixture.controls,
            exact,
            OperationOutcome::Idempotent,
            deadline,
        )
        .await;
        let disarmed =
            !restart_after_establish_participation_holds_task_creation(&fixture.controls, exact);
        fixture.runner.end_and_join().unwrap();
        drop(fixture);
        assert!(
            replay.is_ok(),
            "ended action reentered its removed runner socket: {replay:?}"
        );
        assert!(disarmed);
    }
}
