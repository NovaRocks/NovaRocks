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

//! Session-selected actions for the original Task or node execution.

use std::{
    io::{Read, Write},
    net::Shutdown,
    os::unix::net::UnixStream,
};

use crate::test_controls::{RpcFaultClaim, RpcTestControls};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_dev_controls::QueryLifecycleFaultKind;
use novarocks_execution_types::QueryExecutionId;
use novarocks_execution_types::task_execution::identity::{NodeExecutionRef, TaskIdentity};
use novarocks_execution_types::task_execution::operation::OperationOutcome;
pub fn node_execution_fault(
    controls: &RpcTestControls,
    node_execution: NodeExecutionRef,
    kind: QueryLifecycleFaultKind,
    marker: &str,
) -> Result<Option<RpcFaultClaim>, String> {
    let execution = node_execution.query_execution_id();
    let Some(scope) = controls.claim(kind, execution, node_execution.worker_process_id(), true)?
    else {
        return Ok(None);
    };
    scope.record_hit()?;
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

/// Called only on the blocking host without a registry or transport lock.
pub(crate) fn hold_on_host(
    controls: &RpcTestControls,
    node_execution: NodeExecutionRef,
    kind: QueryLifecycleFaultKind,
    marker: &str,
) -> Result<(), String> {
    let Some(scope) = node_execution_fault(controls, node_execution, kind, marker)? else {
        return Ok(());
    };
    let cancellation = scope.cancellation();
    while cancellation.is_active() && !scope.action_ended()? {
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    Ok(())
}

pub fn hold_socket(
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
pub fn read_release(
    stream: &mut UnixStream,
    cancellation: &novarocks_dev_controls::scope::ControlCancellation,
    deadline: std::time::Instant,
    allow_eof: bool,
) -> Result<(), String> {
    read_release_with_end(stream, cancellation, deadline, allow_eof, || Ok(false))
}
pub fn read_release_with_end(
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
    let held_counters = controls.claim_task(
        QueryLifecycleFaultKind::TaskExecutionFailureHoldFinalCounters,
        identity,
        false,
    )?;
    if held_counters.is_some() || !root_result {
        return Ok(held_counters);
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
    record_execution_fault_hit(identity, scope).map_err(evidence_failure)
}

pub(crate) fn evidence_failure(
    detail: novarocks_execution_types::failure::BoundedDetail,
) -> novarocks_execution::runtime::task::ExecutionFailure {
    novarocks_execution::runtime::task::ExecutionFailure::from_domain(
        TaskExecutionFaultFailure::Evidence(detail),
    )
}

pub fn record_execution_fault_hit(
    identity: TaskIdentity,
    scope: &RpcFaultClaim,
) -> Result<(), novarocks_execution_types::failure::BoundedDetail> {
    scope
        .record_hit()
        .map_err(|detail| novarocks_execution_types::failure::BoundedDetail::truncating(&detail))?;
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

pub fn claim_by_detail(
    controls: &RpcTestControls,
    kind: QueryLifecycleFaultKind,
    execution_id: QueryExecutionId,
    process_id: WorkerProcessId,
) -> Result<Option<RpcFaultClaim>, String> {
    controls.claim(kind, execution_id, process_id, false)
}

/// Parks one exact accepted preparation at its RPC host boundary. The
/// Worker already owns the queued/running position and backing charge; no
/// registry lock or RPC ingress permit is held by this rendezvous.
pub fn hold_task_preparation(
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

/// Holds a real connector reader's original asynchronous close. Ending the exact
/// nominated action releases its owner without altering the connector result.
pub(crate) fn connector_reader_close_hold(
    controls: std::sync::Arc<RpcTestControls>,
    identity: TaskIdentity,
) -> crate::connector_scan_source::ReaderCloseHold {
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

/// Select the terminal reply only after the Worker has accepted its nonempty input.
/// Publication failure leaves rollback with the caller's original reservation.
pub fn activate_terminal_update(
    controls: &RpcTestControls,
    identity: TaskIdentity,
    outcome: OperationOutcome,
    terminal_nonempty: bool,
    activate: impl FnOnce() -> Result<(), String>,
) -> Result<Option<RpcFaultClaim>, String> {
    if !terminal_nonempty || outcome != OperationOutcome::Accepted {
        return Ok(None);
    }
    let execution = identity.query_execution_id();
    let Some(scope) = controls.claim(
        QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop,
        execution,
        identity.worker_process_id(),
        false,
    )?
    else {
        return Ok(None);
    };
    activate()?;
    scope.record_hit()?;
    Ok(Some(scope))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_controls::testkit::{bind_fixture, controlled, end_fixture, task};
    use std::os::unix::net::UnixListener;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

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

    #[test]
    fn preparation_hold_unblocks_on_session_end_and_the_actual_worker_is_joined() {
        let mut fixture = controlled("preparation-hold");
        let path = novarocks_dev_controls::registry_hold_socket_path(&fixture.token).unwrap();
        let listener = UnixListener::bind(&path).unwrap();
        let identity = task(&fixture, 2);
        let controls = Arc::clone(&fixture.controls);
        let worker = std::thread::spawn(move || hold_task_preparation(&controls, identity));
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
}
