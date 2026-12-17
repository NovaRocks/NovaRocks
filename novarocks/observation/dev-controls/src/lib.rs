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

//! Shared fault vocabulary and bounded role-session protocol.
//! Mechanical declarations and runner clients do not grant product control.
//! The role receiver and finite action scopes exist only with `test-controls`;
//! domain owners retain exact target matching and product lifecycle ownership.

/// Capabilities compiled by this owner; activation still requires a role session.
pub const fn compiled_test_capabilities() -> (&'static str, &'static [&'static str]) {
    (
        env!("CARGO_PKG_NAME"),
        &[
            #[cfg(novarocks_dev_controls)]
            "test-controls",
        ],
    )
}

#[cfg(all(unix, feature = "typed"))]
pub mod liveness;
#[cfg(novarocks_dev_controls)]
pub mod scope;
pub mod session;
#[cfg(feature = "typed")]
pub mod target_binding;
#[cfg(all(unix, novarocks_dev_controls))]
pub mod testkit;

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

pub const QUERY_LIFECYCLE_FAULT_DIR_ENV: &str = "NOVAROCKS_SQL_TEST_QUERY_LIFECYCLE_FAULT_DIR";
pub const CLEANUP_FAULT_DIR_ENV: &str = "NOVAROCKS_SQL_TEST_CLEANUP_FAULT_DIR";
/// Runner-owned, debug-only MV publication barrier. Its name describes the
/// durable MV boundary rather than a distributed query-lifecycle phase.
pub const MV_KNOWN_COMMITTED_TRIGGER: &str = "mv-known-committed.trigger";
pub const MV_KNOWN_COMMITTED_MARKER: &str = "mv-known-committed.marker";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum QueryLifecycleFaultKind {
    TerminalAckDrop,
    TerminalSnapshotConflict,
    RuntimeFilterContributionAckDrop,
    /// Drops an accepted Runtime Filter contribution response and asks the
    /// receiver to hold only until that exact retry reaches its ordinary
    /// dedupe owner. This runner-only fault is distinct from the generic
    /// ACK-drop probe because cancellation scenarios do not promise a retry.
    RuntimeFilterContributionAckDropRendezvous,
    RuntimeFilterFeedbackContractDigestCorrupt,
    RuntimeFilterFeedbackUnavailable,
    TaskUpdateTerminalAckDrop,
    /// The selected system scenario can hold only its first nonempty scan queue.
    SplitConsumptionHold,
    /// Close the original MV content-target source before its natural end.
    MvContentTargetEnumerationClose,
    /// Drop one positive output row produced by the MV content author.
    MvContentApplyDropInsert,
    /// Drops the acknowledgement of one `EstablishParticipation` after the
    /// backend has installed the context. The context exists and the coordinator
    /// does not know it, which is the unknown-outcome case the protocol's
    /// idempotent replay exists to survive.
    EstablishParticipationAckDrop,
    /// Drops the acknowledgement of one `CreateTask` after the task is
    /// admitted and running. It is the successor of the retired protocol's
    /// separate Stage and Start acknowledgements, because `CreateTask` is the
    /// task protocol's single admission point rather than two phases.
    CreateTaskAckDrop,
    /// Holds an exact ordinary Create before Worker admission for the runner.
    CreateTaskBeforeWorkerHold,
    /// Drops one `SubscribeTaskStatus` stream after the subscription is
    /// established. Cursors are unconsumed, so the observation is recovered by
    /// resubscribing rather than by re-running anything.
    TaskStatusSubscriptionDrop,
    /// Drops the acknowledgement of one applied lease renewal. It has no
    /// counterpart in the retired lifecycle: the query execution lease is a
    /// domain the task protocol introduced.
    LeaseRenewalAckDrop,
    /// Stops answering lease renewals for the rest of the attempt, rather
    /// than dropping one acknowledgement. The lease then genuinely expires and
    /// the backend must stand its tasks down -- the failure path the retired
    /// protocol's heartbeat-loss case asserted, which a single dropped
    /// acknowledgement cannot reach because the coordinator simply resends it.
    LeaseRenewalStop,
    /// Fails one task's local execution after the task started.
    ///
    /// It is deliberately not an acknowledgement drop: the subject is a task
    /// that was admitted, published RUNNING, and then failed on its own, which
    /// is the only way to observe the attempt-wide stand-down a single
    /// participant's failure must cause. It never fabricates a success and
    /// never skips the create it follows.
    TaskExecutionFailure,
    /// Fails an admitted Task, then withholds only that exact Task's original
    /// convergence frame until its finite runner action ends.
    TaskExecutionFailureHoldConvergence,
    /// Holds the exact original typed reader's asynchronous close.
    ConnectorReadReaderCloseHold,
    /// Park the first cleanup phase of the selected original Root.
    RootStagePending,
    /// Fails only a prepared Root Task after RUNNING and before data polling.
    RootTaskExecutionFailureBeforeData,
    /// Holds the second Root read until the exact runner activation after
    /// a complete visible client prefix, then fails the original live Task.
    /// Client observation grants no ACK or replacement Task authority.
    TaskExecutionFailureAfterVisiblePrefix,
    /// Holds one applied `EstablishParticipation` open so the harness can
    /// replace that exact backend process.
    ///
    /// The successor of the retired `RestartAfterInitAck`: the establish is the task
    /// protocol's first per-backend admission point, so it is where a process
    /// replacement can still be observed against a context the backend really
    /// installed. It fabricates nothing -- it publishes a token-scoped marker
    /// and waits to be killed.
    ///
    /// Its arming is matched rather than consumed. The coordinator's own operation
    /// wait is shorter than the hold, so it replays the establish while the
    /// rendezvous is still waiting, and answering that replay would tell the
    /// coordinator this backend is ready moments before the harness replaces it.
    RestartAfterEstablishParticipation,
    /// Answers one admitted `CreateTask` with the protocol's first-creation
    /// refusal, `InvalidStateOrRequest`.
    ///
    /// The successor of the retired `StageConflictAfterApply`, and the same shape: the
    /// operation really applied -- the task is admitted and running on this
    /// backend -- and only the answer says otherwise. That is what makes the
    /// resulting failure a statement about the coordinator's fence rather than
    /// about the backend's state, because a coordinator that retried or ignored a
    /// refused create would find a working task and the query would succeed.
    ///
    /// A create replay is decided by task identity and never answers with a
    /// content conflict, so the verdict this fault forges is the one a real
    /// first creation can still receive when its body is refused.
    CreateTaskRejectedAfterApply,
    /// Makes one admitted `CreateTask` acknowledgement name a different task
    /// than the request it answers.
    ///
    /// The successor of the retired `StartDigestCorrupt`. The digest that fault corrupted
    /// has no counterpart: the task protocol has no second operation that
    /// commits a previously staged plan, and a descriptor's fingerprint is
    /// derived by the receiver from the bytes it just read, so no request field
    /// can disagree with a plan the receiver already holds. What survives is
    /// the identity half of the same fence -- `TaskIdentity` is indivisible and
    /// an answer that names another task is refused rather than adopted -- so
    /// that is the value this fault misstates.
    CreateTaskReceiptForeignTask,
    /// Makes one delivered task status event name a foreign backend process.
    ///
    /// The successor of the retired `ObservationForeignParticipant`, which swapped the
    /// `ParticipantAttemptRef` of a fragment observation on the retired control
    /// stream. The surviving observation channel is `SubscribeTaskStatus`, and
    /// the identity it carries is the event's own `TaskIdentity`, so the
    /// forgeable fact is that identity's backend process.
    TaskStatusForeignProcess,
    /// Makes one terminal logical feedback publication claim it belongs to
    /// another attempt of the same query.
    ///
    /// It replaces the retired `RuntimeFilterFeedbackForeignParticipant`,
    /// which swapped the publisher's `ParticipantAttemptRef` on the control
    /// stream. The task carrier names no publisher on the wire -- the
    /// coordinator derives it from the `TaskIdentity` it fetched from -- so that
    /// forgery has no expression on the surviving carrier. The attempt the
    /// publication claims is the part a backend can still misstate, and the
    /// coordinator fences it ahead of the pruning winner.
    RuntimeFilterFeedbackForeignAttempt,
    /// Fails one connector writer at commit-fragment egress. It only fails a
    /// writer that already staged its artifacts; it never substitutes a
    /// fabricated carrier, so it cannot become a production fallback.
    ConnectorWriteWriterFailure,
    /// Fails the single root aggregation at commit-fragment carrier
    /// validation. Like the writer fault it only rejects, never repairs.
    ConnectorWriteRootFailure,
    /// Refuses the first real write Root Data before offering it to the FE.
    ConnectorWriteRootReadBeforeDataFailure,
    /// Refuses the original write Root read after its first Data was consumed,
    /// before offering any second Data or End. It does not fail a Task.
    ConnectorWriteRootReadAfterPrefixFailure,
    /// Rejects an ordinary partial aggregate update inside `TableWriter`.
    ConnectorWritePartialUpdateFailure,
    /// Rejects ordinary partial aggregate finalization inside `TableWriter`.
    ConnectorWritePartialFinalizeFailure,
    /// Rejects an ordinary final aggregate merge inside `TableFinish`.
    ConnectorWriteFinalMergeFailure,
    /// Rejects ordinary final aggregate finalization inside `TableFinish`.
    ConnectorWriteFinalFinalizeFailure,
    /// Holds the first append reached by one writer until the owning attempt
    /// is cancelled. This is a debug-only rendezvous used to prove that a
    /// query deadline aborts an already-open provider writer.
    ConnectorWriteAppendHold,
    /// Holds original Exchange deliveries before an RPC exists.
    ExchangeDeliverBeforeRpcHold,
    /// Occupy the actual Data blocking thread on one authenticated Unit.
    ExchangeDeliveryReceiverHold,
    /// Holds a demand-driven Exchange sender before its first backlog registration.
    ExchangeDeliverBeforeDemandHold,
    /// Holds the selected mark join at its original sole build publication point.
    JoinBuildBeforePublishHold,
}

impl QueryLifecycleFaultKind {
    pub const ALL: [Self; 40] = [
        Self::TerminalAckDrop,
        Self::TerminalSnapshotConflict,
        Self::RuntimeFilterContributionAckDrop,
        Self::RuntimeFilterContributionAckDropRendezvous,
        Self::RuntimeFilterFeedbackContractDigestCorrupt,
        Self::RuntimeFilterFeedbackUnavailable,
        Self::TaskUpdateTerminalAckDrop,
        Self::SplitConsumptionHold,
        Self::MvContentTargetEnumerationClose,
        Self::MvContentApplyDropInsert,
        Self::EstablishParticipationAckDrop,
        Self::CreateTaskAckDrop,
        Self::CreateTaskBeforeWorkerHold,
        Self::TaskStatusSubscriptionDrop,
        Self::LeaseRenewalAckDrop,
        Self::LeaseRenewalStop,
        Self::TaskExecutionFailure,
        Self::TaskExecutionFailureHoldConvergence,
        Self::ConnectorReadReaderCloseHold,
        Self::RootStagePending,
        Self::RootTaskExecutionFailureBeforeData,
        Self::TaskExecutionFailureAfterVisiblePrefix,
        Self::RestartAfterEstablishParticipation,
        Self::CreateTaskRejectedAfterApply,
        Self::CreateTaskReceiptForeignTask,
        Self::TaskStatusForeignProcess,
        Self::RuntimeFilterFeedbackForeignAttempt,
        Self::ConnectorWriteWriterFailure,
        Self::ConnectorWriteRootFailure,
        Self::ConnectorWriteRootReadBeforeDataFailure,
        Self::ConnectorWriteRootReadAfterPrefixFailure,
        Self::ConnectorWritePartialUpdateFailure,
        Self::ConnectorWritePartialFinalizeFailure,
        Self::ConnectorWriteFinalMergeFailure,
        Self::ConnectorWriteFinalFinalizeFailure,
        Self::ConnectorWriteAppendHold,
        Self::ExchangeDeliverBeforeRpcHold,
        Self::ExchangeDeliveryReceiverHold,
        Self::ExchangeDeliverBeforeDemandHold,
        Self::JoinBuildBeforePublishHold,
    ];

    pub const fn file_stem(self) -> &'static str {
        match self {
            Self::TerminalAckDrop => "terminal-ack-drop",
            Self::TerminalSnapshotConflict => "terminal-snapshot-conflict",
            Self::RuntimeFilterContributionAckDrop => "runtime-filter-contribution-ack-drop",
            Self::RuntimeFilterContributionAckDropRendezvous => {
                "runtime-filter-contribution-ack-drop-rendezvous"
            }
            Self::RuntimeFilterFeedbackContractDigestCorrupt => {
                "runtime-filter-feedback-contract-digest-corrupt"
            }
            Self::RuntimeFilterFeedbackUnavailable => "runtime-filter-feedback-unavailable",
            Self::SplitConsumptionHold => "split-consumption-hold",
            Self::TaskUpdateTerminalAckDrop => "task-update-terminal-ack-drop",
            Self::MvContentTargetEnumerationClose => "mv-content-target-enumeration-close",
            Self::MvContentApplyDropInsert => "mv-content-apply-drop-insert",
            Self::EstablishParticipationAckDrop => "establish-participation-ack-drop",
            Self::CreateTaskAckDrop => "create-task-ack-drop",
            Self::CreateTaskBeforeWorkerHold => "create-task-before-worker-hold",
            Self::TaskStatusSubscriptionDrop => "task-status-subscription-drop",
            Self::LeaseRenewalAckDrop => "lease-renewal-ack-drop",
            Self::LeaseRenewalStop => "lease-renewal-stop",
            Self::TaskExecutionFailure => "task-execution-failure",
            Self::TaskExecutionFailureHoldConvergence => "task-execution-failure-hold-convergence",
            Self::ConnectorReadReaderCloseHold => "connector-read-reader-close-hold",
            Self::RootStagePending => "root-stage-pending",
            Self::RootTaskExecutionFailureBeforeData => "root-task-execution-failure-before-data",
            Self::TaskExecutionFailureAfterVisiblePrefix => {
                "task-execution-failure-after-visible-prefix"
            }
            Self::RestartAfterEstablishParticipation => "restart-after-establish-participation",
            Self::CreateTaskRejectedAfterApply => "create-task-rejected-after-apply",
            Self::CreateTaskReceiptForeignTask => "create-task-receipt-foreign-task",
            Self::TaskStatusForeignProcess => "task-status-foreign-process",
            Self::RuntimeFilterFeedbackForeignAttempt => "runtime-filter-feedback-foreign-attempt",
            Self::ConnectorWriteWriterFailure => "connector-write-writer-failure",
            Self::ConnectorWriteRootFailure => "connector-write-root-failure",
            Self::ConnectorWriteRootReadBeforeDataFailure => {
                "connector-write-root-read-before-data-failure"
            }
            Self::ConnectorWriteRootReadAfterPrefixFailure => {
                "connector-write-root-read-after-prefix-failure"
            }
            Self::ConnectorWritePartialUpdateFailure => "connector-write-partial-update-failure",
            Self::ConnectorWritePartialFinalizeFailure => {
                "connector-write-partial-finalize-failure"
            }
            Self::ConnectorWriteFinalMergeFailure => "connector-write-final-merge-failure",
            Self::ConnectorWriteFinalFinalizeFailure => "connector-write-final-finalize-failure",
            Self::ConnectorWriteAppendHold => "connector-write-append-hold",
            Self::ExchangeDeliverBeforeRpcHold => "exchange-deliver-before-rpc-hold",
            Self::ExchangeDeliveryReceiverHold => "exchange-delivery-receiver-hold",
            Self::ExchangeDeliverBeforeDemandHold => "exchange-deliver-before-demand-hold",
            Self::JoinBuildBeforePublishHold => "join-build-before-publish-hold",
        }
    }

    pub const fn as_str(self) -> &'static str {
        self.file_stem()
    }

    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.file_stem() == value)
    }
}

/// The faults a test harness may arm by name.
///
/// It is deliberately an allowlist rather than the whole declared set: a
/// harness gets the closeout faults it needs, never a generic lifecycle hook.
/// Both the SQL runner's directive vocabulary and the cluster harness's
/// arm-by-kind path read this list, so a fault that belongs to one belongs to
/// both.
pub const RUNNER_RFO_KINDS: [QueryLifecycleFaultKind; 34] = [
    QueryLifecycleFaultKind::RuntimeFilterContributionAckDrop,
    QueryLifecycleFaultKind::RuntimeFilterContributionAckDropRendezvous,
    QueryLifecycleFaultKind::RuntimeFilterFeedbackContractDigestCorrupt,
    QueryLifecycleFaultKind::RuntimeFilterFeedbackUnavailable,
    QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop,
    QueryLifecycleFaultKind::MvContentApplyDropInsert,
    // The task protocol's four core-operation faults. Each drops an
    // acknowledgement the backend already earned; none of them skips the
    // operation, because a fault that never applied anything would exercise
    // no replay path at all.
    QueryLifecycleFaultKind::EstablishParticipationAckDrop,
    QueryLifecycleFaultKind::CreateTaskAckDrop,
    QueryLifecycleFaultKind::TaskStatusSubscriptionDrop,
    QueryLifecycleFaultKind::LeaseRenewalAckDrop,
    QueryLifecycleFaultKind::LeaseRenewalStop,
    // The task protocol's two non-acknowledgement faults. One fails a task
    // that really started; the other holds an applied establish open so the
    // harness can replace that exact backend process. Neither can be written
    // as an acknowledgement drop, because in both cases the answer arriving
    // is not what the case is about.
    QueryLifecycleFaultKind::TaskExecutionFailure,
    QueryLifecycleFaultKind::TaskExecutionFailureHoldConvergence,
    QueryLifecycleFaultKind::ConnectorReadReaderCloseHold,
    QueryLifecycleFaultKind::RootTaskExecutionFailureBeforeData,
    QueryLifecycleFaultKind::TaskExecutionFailureAfterVisiblePrefix,
    QueryLifecycleFaultKind::RestartAfterEstablishParticipation,
    // The exact ordinary Create remains outside Worker admission until the
    // runner releases it, proving unknown ownership during root completion.
    QueryLifecycleFaultKind::CreateTaskBeforeWorkerHold,
    // The task protocol's three identity-fencing faults, successors of the
    // retired protocol's `stage-conflict-after-apply`, `start-digest-corrupt`
    // and `observation-foreign-participant`. Each misstates one fact on the
    // wire after the operation it follows has genuinely applied: the create's
    // verdict, the create acknowledgement's task, and a status event's backend
    // process. None of them skips an operation, and none fabricates a success.
    QueryLifecycleFaultKind::CreateTaskRejectedAfterApply,
    QueryLifecycleFaultKind::CreateTaskReceiptForeignTask,
    QueryLifecycleFaultKind::TaskStatusForeignProcess,
    QueryLifecycleFaultKind::RuntimeFilterFeedbackForeignAttempt,
    // The write data plane faults only ever reject at exact execution
    // boundaries; none substitutes a carrier or aggregate value.
    QueryLifecycleFaultKind::ConnectorWriteWriterFailure,
    QueryLifecycleFaultKind::ConnectorWriteRootFailure,
    QueryLifecycleFaultKind::ConnectorWriteRootReadBeforeDataFailure,
    QueryLifecycleFaultKind::ConnectorWriteRootReadAfterPrefixFailure,
    QueryLifecycleFaultKind::ConnectorWritePartialUpdateFailure,
    QueryLifecycleFaultKind::ConnectorWritePartialFinalizeFailure,
    QueryLifecycleFaultKind::ConnectorWriteFinalMergeFailure,
    QueryLifecycleFaultKind::ConnectorWriteFinalFinalizeFailure,
    QueryLifecycleFaultKind::ConnectorWriteAppendHold,
    QueryLifecycleFaultKind::ExchangeDeliverBeforeRpcHold,
    QueryLifecycleFaultKind::ExchangeDeliveryReceiverHold,
    QueryLifecycleFaultKind::ExchangeDeliverBeforeDemandHold,
];

pub fn parse_runner_rfo_kind(value: &str) -> Option<QueryLifecycleFaultKind> {
    QueryLifecycleFaultKind::parse(value).filter(|kind| RUNNER_RFO_KINDS.contains(kind))
}

pub fn runner_rfo_kind_names() -> impl Iterator<Item = &'static str> {
    RUNNER_RFO_KINDS
        .into_iter()
        .map(QueryLifecycleFaultKind::file_stem)
}

pub fn mv_known_committed_trigger_path(root: &Path) -> PathBuf {
    root.join(MV_KNOWN_COMMITTED_TRIGGER)
}

pub fn mv_known_committed_marker_path(root: &Path) -> PathBuf {
    root.join(MV_KNOWN_COMMITTED_MARKER)
}

pub fn arm_path(root: &Path, backend_index: usize, kind: QueryLifecycleFaultKind) -> PathBuf {
    root.join(format!("be-{backend_index}.{}.arm", kind.file_stem()))
}

pub fn trigger_path(root: &Path, backend_index: usize, kind: QueryLifecycleFaultKind) -> PathBuf {
    root.join(format!("be-{backend_index}.{}.trigger", kind.file_stem()))
}

/// Token-scoped socket for the runner's exact pre-Worker Create hold.
pub fn create_before_worker_rendezvous_socket_path(token: &str) -> Result<PathBuf, String> {
    let path = restart_after_establish_rendezvous_socket_path(token)?;
    Ok(path.with_file_name(format!("nr-cbw-{token}.sock")))
}

/// Returns the short, token-scoped Unix socket name used by the debug-only
/// establish-before-restart rendezvous.
///
/// The lifecycle-fault root is intentionally not used as the socket parent:
/// worktree paths can exceed the platform Unix-socket pathname limit. The
/// runner owns binding and unlinking this path, while the BE merely connects
/// with the already validated lifecycle-fault token.
pub fn restart_after_establish_rendezvous_socket_path(token: &str) -> Result<PathBuf, String> {
    if token.is_empty()
        || !token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    {
        return Err("restart-after-establish rendezvous token is invalid".to_string());
    }
    // `temp_dir()` may itself be a long per-user macOS sandbox path. A Unix
    // socket is addressed by its literal pathname, so use the conventional
    // short shared temporary parent; the validated, runner-minted token keeps
    // each rendezvous name unique.
    let path = PathBuf::from("/tmp").join(format!("nr-rfo-{token}.sock"));
    if path.to_string_lossy().len() > 100 {
        return Err(format!(
            "restart-after-establish rendezvous socket path is too long: {}",
            path.display()
        ));
    }
    Ok(path)
}

pub const ROLE_LIFECYCLE_DOMAIN: &str = "role-management-lifecycle";
/// Suspend renewal after the first accepted announcement on a single-destination worker.
pub const ROLE_AFTER_ANNOUNCEMENT: &str = "after-announcement";
pub const ROLE_BEFORE_READY: &str = "before-ready";
pub const ROLE_SHARED_PANIC: &str = "shared-panic";
pub const ROLE_LISTENER_JOIN: &str = "listener-join";
pub const ROLE_AFTER_WORKER_DRAIN: &str = "after-worker-drain";
pub const ROLE_METRICS_GATHER: &str = "metrics-gather";
pub const ROLE_METRICS_GATHER_HEADER: &str = "x-novarocks-role-observation";

/// Runner-owned socket for one exact development role lifecycle observation.
pub fn role_lifecycle_hold_socket_path(token: &str) -> Result<PathBuf, String> {
    if token.is_empty()
        || !token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        || token.len() > 80
    {
        return Err("role lifecycle hold token is invalid".into());
    }
    Ok(PathBuf::from("/tmp").join(format!("nr-role-{token}.sock")))
}

/// Short runner-owned debug rendezvous for one ordinary RPC handler hold.
/// The token is unique per request; the backend reports its process identity
/// over the connected socket before the runner releases that exact closure.
pub fn rpc_ingress_hold_socket_path(token: &str) -> Result<PathBuf, String> {
    if token.is_empty()
        || !token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    {
        return Err("RPC ingress hold token is invalid".to_string());
    }
    let path = PathBuf::from("/tmp").join(format!("nr-ni-{token}.sock"));
    if path.to_string_lossy().len() > 100 {
        return Err(format!(
            "RPC ingress hold socket path is too long: {}",
            path.display()
        ));
    }
    Ok(path)
}

/// Runner-owned rendezvous for holding the real Worker registry mutex.
/// Kept separate from the ordinary closure hold so their markers cannot mix.
pub fn registry_hold_socket_path(token: &str) -> Result<PathBuf, String> {
    if token.is_empty()
        || !token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    {
        return Err("RPC registry hold token is invalid".to_string());
    }
    let path = PathBuf::from("/tmp").join(format!("nr-nir-{token}.sock"));
    if path.to_string_lossy().len() > 100 {
        return Err(format!(
            "RPC registry hold socket path is too long: {}",
            path.display()
        ));
    }
    Ok(path)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum CleanupFaultKind {
    DeleteFailed,
    DropDeleteResponse,
    ReceiptWriteFailed,
    CheckpointFailed,
    KillFeAfterDelete,
}

impl CleanupFaultKind {
    pub const ALL: [Self; 5] = [
        Self::DeleteFailed,
        Self::DropDeleteResponse,
        Self::ReceiptWriteFailed,
        Self::CheckpointFailed,
        Self::KillFeAfterDelete,
    ];

    pub const fn directive_name(self) -> &'static str {
        match self {
            Self::DeleteFailed => "delete_failed",
            Self::DropDeleteResponse => "drop_delete_response",
            Self::ReceiptWriteFailed => "receipt_write_failed",
            Self::CheckpointFailed => "checkpoint_failed",
            Self::KillFeAfterDelete => "kill_fe_after_delete",
        }
    }

    pub const fn file_stem(self) -> &'static str {
        match self {
            Self::DeleteFailed => "delete-failed",
            Self::DropDeleteResponse => "drop-delete-response",
            Self::ReceiptWriteFailed => "receipt-write-failed",
            Self::CheckpointFailed => "checkpoint-failed",
            Self::KillFeAfterDelete => "kill-fe-after-delete",
        }
    }
}

pub fn parse_cleanup_fault_directive(value: &str) -> Option<CleanupFaultKind> {
    CleanupFaultKind::ALL
        .into_iter()
        .find(|kind| kind.directive_name() == value)
}

pub fn cleanup_fault_directive_names() -> impl Iterator<Item = &'static str> {
    CleanupFaultKind::ALL
        .into_iter()
        .map(CleanupFaultKind::directive_name)
}

pub fn cleanup_trigger_path(root: &Path, kind: CleanupFaultKind) -> PathBuf {
    root.join(format!("{}.trigger", kind.file_stem()))
}

pub fn claim_cleanup_fault(root: &Path, kind: CleanupFaultKind) -> Result<bool, String> {
    let trigger = cleanup_trigger_path(root, kind);
    let sequence = NEXT_CLAIM.fetch_add(1, Ordering::Relaxed);
    let claimed = root.join(format!(
        ".{}.claimed-{}-{}",
        kind.file_stem(),
        std::process::id(),
        sequence
    ));
    match fs::rename(&trigger, &claimed) {
        Ok(()) => {
            fs::remove_file(&claimed).map_err(|error| {
                format!(
                    "remove claimed cleanup fault {}: {error}",
                    claimed.display()
                )
            })?;
            Ok(true)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(format!(
            "claim cleanup fault {}: {error}",
            trigger.display()
        )),
    }
}

static NEXT_CLAIM: AtomicU64 = AtomicU64::new(1);

#[cfg(feature = "typed")]
mod typed {
    use super::*;
    use novarocks_cluster_types::WorkerProcessId;
    use novarocks_execution_types::{AttemptId, QueryExecutionId};
    use std::collections::BTreeMap;
    use std::io::Write;

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct QueryLifecycleFaultScope {
        pub token: String,
        pub execution_id: QueryExecutionId,
        pub backend_index: usize,
        pub process_id: WorkerProcessId,
    }

    pub fn bind_armed_fault(
        root: &Path,
        kind: QueryLifecycleFaultKind,
        execution_id: QueryExecutionId,
        backend_index: usize,
        process_id: WorkerProcessId,
    ) -> Result<Option<QueryLifecycleFaultScope>, String> {
        let arm = arm_path(root, backend_index, kind);
        // Consume eligibility before publishing: a BE may claim the trigger
        // immediately, while another FE binder is still visiting this arm.
        // A unique rename gives exactly one binder ownership of the token.
        let claimed = arm.with_extension(format!(
            "arm-claimed-{}-{}",
            std::process::id(),
            NEXT_CLAIM.fetch_add(1, Ordering::Relaxed)
        ));
        match fs::rename(&arm, &claimed) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(format!("claim {}: {error}", arm.display())),
        }
        let result = (|| {
            let contents = fs::read_to_string(&claimed)
                .map_err(|error| format!("read {}: {error}", claimed.display()))?;
            let fields = parse_fields(&contents)?;
            let token = required_token(&fields)?;
            let armed_backend_index = required_usize(&fields, "backend_index")?;
            if armed_backend_index != backend_index {
                return Err(format!(
                    "fault arm backend_index {armed_backend_index} does not match path backend {backend_index}"
                ));
            }
            let scope = QueryLifecycleFaultScope {
                token,
                execution_id,
                backend_index,
                process_id,
            };
            let trigger = trigger_path(root, backend_index, kind);
            publish_new(&trigger, serialize_scope(&scope).as_bytes())?;
            Ok(scope)
        })();
        match result {
            Ok(scope) => {
                fs::remove_file(&claimed)
                    .map_err(|error| format!("consume {}: {error}", claimed.display()))?;
                Ok(Some(scope))
            }
            Err(error) => {
                // Restore a refused arm for diagnosis/retry without replacing
                // a newer harness arm. If restoration fails, retain the claim
                // and report its exact path instead of losing the token.
                restore_claimed_file(&claimed, &arm)
                    .map_err(|restore_error| format!("{error}; {restore_error}"))?;
                Err(error)
            }
        }
    }

    /// Matches an armed fault without consuming it.
    ///
    /// A one-shot claim answers "perturb this one operation". Some faults have
    /// to answer "keep perturbing every one of these until the attempt ends" --
    /// a lease that genuinely expires needs every renewal refused, not one.
    /// Consuming the trigger would make the second renewal succeed and the
    /// lease survive, which is the opposite of what such a case asserts.
    pub fn match_persistent_fault(
        root: &Path,
        kind: QueryLifecycleFaultKind,
        execution_id: QueryExecutionId,
        backend_index: usize,
        process_id: WorkerProcessId,
    ) -> Result<Option<QueryLifecycleFaultScope>, String> {
        let trigger = trigger_path(root, backend_index, kind);
        let contents = match fs::read_to_string(&trigger) {
            Ok(value) => value,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(format!("read {}: {error}", trigger.display())),
        };
        let scope = parse_scope(&contents)?;
        if scope.execution_id != execution_id
            || scope.backend_index != backend_index
            || scope.process_id != process_id
        {
            return Ok(None);
        }
        Ok(Some(scope))
    }

    pub fn claim_matching_fault(
        root: &Path,
        kind: QueryLifecycleFaultKind,
        execution_id: QueryExecutionId,
        backend_index: usize,
        process_id: WorkerProcessId,
    ) -> Result<Option<QueryLifecycleFaultScope>, String> {
        let trigger = trigger_path(root, backend_index, kind);
        let contents = match fs::read_to_string(&trigger) {
            Ok(value) => value,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(format!("read {}: {error}", trigger.display())),
        };
        let scope = parse_scope(&contents)?;
        if scope.execution_id != execution_id
            || scope.backend_index != backend_index
            || scope.process_id != process_id
        {
            return Ok(None);
        }
        claim_observed_scope(&trigger, scope)
    }

    /// Claims a runner fault by its authoritative process identity. The file
    /// name keeps the runner's local backend index solely as an arm location;
    /// a BE never treats that ordinal as membership identity.
    pub fn claim_matching_fault_for_process(
        root: &Path,
        kind: QueryLifecycleFaultKind,
        execution_id: QueryExecutionId,
        process_id: WorkerProcessId,
    ) -> Result<Option<QueryLifecycleFaultScope>, String> {
        let suffix = format!(".{}.trigger", kind.file_stem());
        for entry in
            fs::read_dir(root).map_err(|error| format!("read {}: {error}", root.display()))?
        {
            let entry = entry.map_err(|error| format!("read {} entry: {error}", root.display()))?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if !name.starts_with("be-") || !name.ends_with(&suffix) {
                continue;
            }
            let path = entry.path();
            let contents = match fs::read_to_string(&path) {
                Ok(value) => value,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(format!("read {}: {error}", path.display())),
            };
            let scope = parse_scope(&contents)?;
            if scope.execution_id != execution_id || scope.process_id != process_id {
                continue;
            }
            if let Some(scope) = claim_observed_scope(&path, scope)? {
                return Ok(Some(scope));
            }
        }
        Ok(None)
    }

    /// Claims an arm-bound token from the first receiver that has accepted a
    /// matching runtime-filter Contribution. The arm's backend identity
    /// remains part of the stored scope for provenance, but is intentionally
    /// not an eligibility condition: remote materialization can accept the
    /// contribution on a different BE than the producer placement.
    pub fn claim_matching_receiver_agnostic_fault(
        root: &Path,
        kind: QueryLifecycleFaultKind,
        execution_id: QueryExecutionId,
    ) -> Result<Option<QueryLifecycleFaultScope>, String> {
        let suffix = format!(".{}.trigger", kind.file_stem());
        let entries =
            fs::read_dir(root).map_err(|error| format!("read {}: {error}", root.display()))?;
        for entry in entries {
            let entry = entry.map_err(|error| format!("read {} entry: {error}", root.display()))?;
            let path = entry.path();
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if !name.starts_with("be-") || !name.ends_with(&suffix) {
                continue;
            }
            let contents = match fs::read_to_string(&path) {
                Ok(value) => value,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(format!("read {}: {error}", path.display())),
            };
            let scope = parse_scope(&contents)?;
            if scope.execution_id != execution_id {
                continue;
            }
            if let Some(scope) = claim_observed_scope(&path, scope)? {
                return Ok(Some(scope));
            }
        }
        Ok(None)
    }

    /// Reading selects an eligible scope; renaming, rather than unlinking,
    /// grants one claimant ownership. Revalidate after the rename so a trigger
    /// replaced between selection and claim cannot perturb another attempt.
    fn claim_observed_scope(
        trigger: &Path,
        observed: QueryLifecycleFaultScope,
    ) -> Result<Option<QueryLifecycleFaultScope>, String> {
        let claimed = trigger.with_extension(format!(
            "trigger-claimed-{}-{}",
            std::process::id(),
            NEXT_CLAIM.fetch_add(1, Ordering::Relaxed)
        ));
        match fs::rename(trigger, &claimed) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(format!("claim {}: {error}", trigger.display())),
        }
        let result = (|| {
            let contents = fs::read_to_string(&claimed)
                .map_err(|error| format!("read {}: {error}", claimed.display()))?;
            let scope = parse_scope(&contents)?;
            if scope != observed {
                return Err(format!(
                    "fault scope changed while claiming {}",
                    trigger.display()
                ));
            }
            Ok(scope)
        })();
        match result {
            Ok(scope) => {
                fs::remove_file(&claimed)
                    .map_err(|error| format!("consume {}: {error}", claimed.display()))?;
                Ok(Some(scope))
            }
            Err(error) => {
                restore_claimed_file(&claimed, trigger)
                    .map_err(|restore_error| format!("{error}; {restore_error}"))?;
                Err(error)
            }
        }
    }

    fn restore_claimed_file(claimed: &Path, original: &Path) -> Result<(), String> {
        // A hard link never replaces a newer arm/trigger at the original path.
        fs::hard_link(claimed, original).map_err(|error| {
            format!(
                "restore {}: {error}; retained claim {}",
                original.display(),
                claimed.display()
            )
        })?;
        fs::remove_file(claimed).map_err(|error| format!("remove {}: {error}", claimed.display()))
    }

    pub fn observe_matching_fault(
        root: &Path,
        kind: QueryLifecycleFaultKind,
        execution_id: QueryExecutionId,
        backend_index: usize,
        process_id: WorkerProcessId,
    ) -> Result<Option<QueryLifecycleFaultScope>, String> {
        let trigger = trigger_path(root, backend_index, kind);
        let contents = match fs::read_to_string(&trigger) {
            Ok(value) => value,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(format!("read {}: {error}", trigger.display())),
        };
        let scope = parse_scope(&contents)?;
        if scope.execution_id != execution_id
            || scope.backend_index != backend_index
            || scope.process_id != process_id
        {
            return Ok(None);
        }
        Ok(Some(scope))
    }

    #[cfg(all(test, novarocks_dev_controls))]
    mod tests;

    fn serialize_scope(scope: &QueryLifecycleFaultScope) -> String {
        format!(
            "token={}\nexecution_hi={}\nexecution_lo={}\nattempt={}\nbackend_index={}\nprocess_id={}\n",
            scope.token,
            scope.execution_id.query_id().high(),
            scope.execution_id.query_id().low(),
            scope.execution_id.attempt_id().get(),
            scope.backend_index,
            scope.process_id
        )
    }
    fn parse_scope(contents: &str) -> Result<QueryLifecycleFaultScope, String> {
        let fields = parse_fields(contents)?;
        let query_id = novarocks_execution_types::QueryId::new(
            required_i64(&fields, "execution_hi")?,
            required_i64(&fields, "execution_lo")?,
        );
        let attempt =
            AttemptId::new(required_u64(&fields, "attempt")?).map_err(|error| error.to_string())?;
        let execution_id =
            QueryExecutionId::new(query_id, attempt).map_err(|error| error.to_string())?;
        Ok(QueryLifecycleFaultScope {
            token: required_token(&fields)?,
            execution_id,
            backend_index: required_usize(&fields, "backend_index")?,
            process_id: fields
                .get("process_id")
                .ok_or_else(|| "missing fault field \"process_id\"".to_string())?
                .parse::<WorkerProcessId>()
                .map_err(|error| format!("invalid fault process_id: {error}"))?,
        })
    }
    fn parse_fields(contents: &str) -> Result<BTreeMap<&str, &str>, String> {
        let mut fields = BTreeMap::new();
        for line in contents.lines() {
            let (key, value) = line
                .split_once('=')
                .ok_or_else(|| format!("malformed fault field {line:?}"))?;
            if key.is_empty() || value.is_empty() || fields.insert(key, value).is_some() {
                return Err(format!("invalid or duplicate fault field {key:?}"));
            }
        }
        Ok(fields)
    }
    fn required_token(fields: &BTreeMap<&str, &str>) -> Result<String, String> {
        let token = fields
            .get("token")
            .ok_or_else(|| "fault scope missing token".to_string())?;
        if !token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        {
            return Err("fault scope token is invalid".to_string());
        }
        Ok((*token).to_string())
    }
    fn required_u64(fields: &BTreeMap<&str, &str>, key: &str) -> Result<u64, String> {
        fields
            .get(key)
            .ok_or_else(|| format!("fault scope missing {key}"))?
            .parse()
            .map_err(|error| format!("invalid fault scope {key}: {error}"))
    }
    fn required_i64(fields: &BTreeMap<&str, &str>, key: &str) -> Result<i64, String> {
        fields
            .get(key)
            .ok_or_else(|| format!("fault scope missing {key}"))?
            .parse()
            .map_err(|error| format!("invalid fault scope {key}: {error}"))
    }
    fn required_usize(fields: &BTreeMap<&str, &str>, key: &str) -> Result<usize, String> {
        fields
            .get(key)
            .ok_or_else(|| format!("fault scope missing {key}"))?
            .parse()
            .map_err(|error| format!("invalid fault scope {key}: {error}"))
    }
    fn publish_new(path: &Path, contents: &[u8]) -> Result<(), String> {
        static NEXT_STAGING: AtomicU64 = AtomicU64::new(1);
        let staging = path.with_extension(format!(
            "binding-{}-{}",
            std::process::id(),
            NEXT_STAGING.fetch_add(1, Ordering::Relaxed)
        ));
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&staging)
            .map_err(|error| format!("create {}: {error}", staging.display()))?;
        file.write_all(contents)
            .map_err(|error| format!("write {}: {error}", staging.display()))?;
        drop(file);
        if let Err(error) = fs::hard_link(&staging, path) {
            let _ = fs::remove_file(&staging);
            return Err(format!("publish {}: {error}", path.display()));
        }
        let _ = fs::remove_file(staging);
        Ok(())
    }
}

#[cfg(feature = "typed")]
pub use typed::*;

// Refuse flags that would make capability reporting disagree with compiled seams.
#[cfg(any(
    all(novarocks_dev_controls, not(debug_assertions)),
    all(not(novarocks_dev_controls), debug_assertions)
))]
compile_error!("novarocks_dev_controls must match debug_assertions");

pub const STATEMENT_WORK_HOLD_DOMAIN: &str = "statement-work-hold";
pub const HOLD_FE_COMMAND: &str = "fe-command";
pub const HOLD_REST_HANDOFF: &str = "rest-handoff";
pub const HOLD_COMMITTED_CLEANUP: &str = "committed-cleanup";
#[cfg(feature = "typed")]
pub mod statement_work;
