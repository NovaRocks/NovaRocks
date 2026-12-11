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

use crate::cluster::TestClusterOwner;
use crate::types::QueryMeta;
use anyhow::{Context, Result, bail};
use std::io::{Read, Write};
use std::net::Shutdown;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, sleep};
use std::time::{Duration, Instant};

/// The current statement's own cancellation capability. Each SQL step owns
/// one slot, installed after POST and before the first execution GET.
#[derive(Clone, Default)]
pub(crate) struct QueryCancelSlot(Arc<Mutex<Option<novarocks_test_trino_client::CancelHandle>>>);

impl QueryCancelSlot {
    pub(crate) fn install(
        &self,
        handle: novarocks_test_trino_client::CancelHandle,
    ) -> Result<(), String> {
        *self
            .0
            .lock()
            .map_err(|_| "client query cancellation slot lock poisoned")? = Some(handle);
        Ok(())
    }

    pub(crate) fn clear(&self) -> Result<(), String> {
        *self
            .0
            .lock()
            .map_err(|_| "client query cancellation slot lock poisoned")? = None;
        Ok(())
    }

    fn try_cancel_until(&self, deadline: Instant) -> Result<bool> {
        let handle = self
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("client query cancellation slot lock poisoned"))?
            .clone();
        let Some(handle) = handle else {
            return Ok(false);
        };
        handle.delete(deadline).map_err(anyhow::Error::new)?;
        Ok(true)
    }

    fn cancel_until(&self, deadline: Instant) -> Result<()> {
        if !self.try_cancel_until(deadline)? {
            bail!("selected client query has no installed cancellation handle");
        }
        Ok(())
    }
}

#[cfg(not(test))]
const POST_FRAGMENT_START_TIMEOUT: Duration = Duration::from_secs(30);
#[cfg(test)]
const POST_FRAGMENT_START_TIMEOUT: Duration = Duration::from_secs(1);
const POST_FRAGMENT_START_POLL_INTERVAL: Duration = Duration::from_millis(10);
/// The armed kind name of the task protocol's establish rendezvous.
///
/// It is armed through the generic lifecycle-fault hook, which takes the kind
/// by name, so the runner and the backend agree on this one string.
const RESTART_AFTER_ESTABLISH_PARTICIPATION: &str = "restart-after-establish-participation";
/// The token-scoped marker that rendezvous publishes.
const PARTICIPATION_ESTABLISH_OBSERVED: &str =
    novarocks_failpoint::observation_marker::PARTICIPATION_ESTABLISH_OBSERVED;
/// The coordinator phase barrier retains its frozen wire action label. The runner
/// sends client DELETE for its own Trino statement before releasing the barrier.
const LIFECYCLE_PHASE_ACTION: &str = "kill_query";
/// What a replaced backend process must not be found doing.
///
/// A restart proof is only as good as the markers it looks for: a fresh
/// process that re-published the old attempt's admission evidence would have
/// restored state it must never restore, and a marker family that names its
/// process identity differently has to be read with that family's own field
/// name. Both are protocol facts, so both are named per protocol rather than
/// assumed.
#[derive(Copy, Clone)]
struct RestartNonRestoreContract {
    kind: &'static str,
    forbidden: &'static [&'static str],
    families: &'static [novarocks_failpoint::observation_marker::MarkerFamily],
    identity_field: &'static str,
}

/// The task protocol's contract.
///
/// The two forbidden markers are the protocol's only two admission points: a
/// context this process established, and a task it admitted. Its marker family
/// names the backend process in `backend=` rather than `process_id=`, because
/// a task-protocol identity is a component of the operation's identity rather
/// than a separate attribution field.
const TASK_RESTART_CONTRACT: RestartNonRestoreContract = RestartNonRestoreContract {
    kind: "be-restart-after-establish-participation",
    forbidden: &[
        novarocks_failpoint::observation_marker::PARTICIPATION_ESTABLISH_APPLIED,
        novarocks_failpoint::observation_marker::TASK_CREATE_APPLIED,
    ],
    families: &[
        novarocks_failpoint::observation_marker::MarkerFamily::Task,
        novarocks_failpoint::observation_marker::MarkerFamily::Participation,
    ],
    identity_field: "backend",
};

const QUERY_RUNNING: u8 = 0;
const FAULT_CLAIMED: u8 = 1;
const QUERY_DONE: u8 = 2;

/// Runner side of the debug-only establish-before-restart rendezvous.
///
/// The listener exists before the query starts. A BE can therefore block its
/// accepted Establish RPC until the runner has received the exact token and
/// completed the replacement action; no log polling interval sits between
/// those two causally related events.
struct RestartAfterEstablishRendezvous {
    path: PathBuf,
    token: String,
    listener: UnixListener,
}

impl RestartAfterEstablishRendezvous {
    const QUERY_COMPLETED: &'static [u8] = b"query-completed";

    fn bind(token: &str) -> Result<Self> {
        let path = novarocks_failpoint::restart_after_establish_rendezvous_socket_path(token)
            .map_err(anyhow::Error::msg)?;
        if path.exists() {
            std::fs::remove_file(&path)
                .with_context(|| format!("remove stale restart rendezvous {}", path.display()))?;
        }
        let listener = UnixListener::bind(&path)
            .with_context(|| format!("bind restart rendezvous {}", path.display()))?;
        Ok(Self {
            path,
            token: token.to_owned(),
            listener,
        })
    }

    /// Waits for either the BE's exact lifecycle-fault token or the parent
    /// thread's query-completed wakeup. The blocking accept has no polling
    /// window; a deadline still fail-closes an accidentally untriggered fault.
    fn wait_for_trigger(&self, deadline: Instant) -> Result<Option<UnixStream>> {
        let listener = self
            .listener
            .try_clone()
            .context("clone restart rendezvous listener")?;
        let token = self.token.clone();
        std::thread::scope(|scope| -> Result<Option<UnixStream>> {
            let (sender, receiver) = std::sync::mpsc::sync_channel(1);
            scope.spawn(move || {
                let result = (|| -> Result<Option<UnixStream>> {
                    let (mut stream, _) = listener.accept().context("accept restart rendezvous")?;
                    let mut payload = Vec::new();
                    stream
                        .read_to_end(&mut payload)
                        .context("read restart rendezvous token")?;
                    if payload == token.as_bytes() {
                        return Ok(Some(stream));
                    }
                    if payload == Self::QUERY_COMPLETED {
                        return Ok(None);
                    }
                    bail!("restart rendezvous received an unexpected token")
                })();
                let _ = sender.send(result);
            });
            match receiver.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                Ok(result) => result,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    Self::cancel_path(&self.path);
                    let _ = receiver.recv();
                    bail!("timed out waiting for establish-before-restart rendezvous")
                }
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    bail!("restart rendezvous worker disconnected before an arrival")
                }
            }
        })
    }

    fn cancel_path(path: &Path) {
        let Ok(mut stream) = UnixStream::connect(path) else {
            return;
        };
        let _ = stream.write_all(Self::QUERY_COMPLETED);
        let _ = stream.shutdown(Shutdown::Write);
    }
}

impl Drop for RestartAfterEstablishRendezvous {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

struct ActiveQueryFaultState {
    state: AtomicU8,
}

impl ActiveQueryFaultState {
    fn new() -> Self {
        Self {
            state: AtomicU8::new(QUERY_RUNNING),
        }
    }

    fn claim_fault(&self) -> bool {
        self.state
            .compare_exchange(
                QUERY_RUNNING,
                FAULT_CLAIMED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    fn mark_query_done(&self) -> bool {
        self.state.swap(QUERY_DONE, Ordering::AcqRel) != QUERY_DONE
    }

    fn query_is_done(&self) -> bool {
        self.state.load(Ordering::Acquire) == QUERY_DONE
    }
}

/// Retains cleanup failures when a step exits before explicit settlement.
/// The case owner consumes these before publishing its verdict.
#[derive(Clone, Default)]
pub(crate) struct FaultStepCleanupErrors(Arc<Mutex<Vec<(usize, String)>>>);

impl FaultStepCleanupErrors {
    pub(crate) fn take(&self) -> Vec<(usize, String)> {
        let mut failures = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        std::mem::take(&mut *failures)
    }
}

#[derive(Clone, Copy)]
enum FaultStepCleanupKind {
    QueryLifecycle,
    ConnectorCleanup,
}

pub(crate) struct FaultStepGuard {
    server: Option<Arc<Mutex<Box<dyn TestClusterOwner>>>>,
    kind: FaultStepCleanupKind,
    query_number: usize,
    fallback_errors: FaultStepCleanupErrors,
}

impl FaultStepGuard {
    fn clear(&mut self) -> Result<()> {
        let Some(server) = self.server.take() else {
            return Ok(());
        };
        let (mut server, poisoned) = match server.lock() {
            Ok(server) => (server, false),
            Err(poisoned) => (poisoned.into_inner(), true),
        };
        // Even a poisoned handle must attempt the actual cleanup. Poisoning
        // remains a failure after that attempt rather than hiding its result.
        let result = match self.kind {
            FaultStepCleanupKind::QueryLifecycle => server.clear_query_lifecycle_faults(),
            FaultStepCleanupKind::ConnectorCleanup => server.clear_cleanup_faults(),
        };
        match (poisoned, result) {
            (false, result) => result,
            (true, Ok(())) => {
                bail!("fault step server handle mutex is poisoned; cleanup attempted")
            }
            (true, Err(error)) => {
                bail!("fault step server handle mutex is poisoned; cleanup failed: {error:#}")
            }
        }
    }

    pub(crate) fn finish(mut self) -> Result<()> {
        self.clear()
    }
}

impl Drop for FaultStepGuard {
    fn drop(&mut self) {
        if let Err(error) = self.clear() {
            let action = match self.kind {
                FaultStepCleanupKind::QueryLifecycle => "query lifecycle",
                FaultStepCleanupKind::ConnectorCleanup => "connector cleanup",
            };
            let message = format!("{action} fault cleanup: {error:#}");
            eprintln!("failed SQL step {} cleanup: {message}", self.query_number);
            self.fallback_errors
                .0
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push((self.query_number, message));
        }
    }
}

pub(crate) fn cleanup_fault_step_guard(
    meta: &QueryMeta,
    server: Arc<Mutex<Box<dyn TestClusterOwner>>>,
    query_number: usize,
    fallback_errors: FaultStepCleanupErrors,
) -> FaultStepGuard {
    FaultStepGuard {
        server: meta.cleanup_fault.is_some().then_some(server),
        kind: FaultStepCleanupKind::ConnectorCleanup,
        query_number,
        fallback_errors,
    }
}

pub(crate) fn query_lifecycle_fault_step_guard(
    meta: &QueryMeta,
    server: Arc<Mutex<Box<dyn TestClusterOwner>>>,
    query_number: usize,
    fallback_errors: FaultStepCleanupErrors,
) -> FaultStepGuard {
    let armed = meta.kill_fe_after_mv_known_committed_before_projector_cas
        || meta
            .restart_be_after_establish_participation_index
            .is_some()
        || meta.cancel_query_after_be_log_contains.is_some()
        || meta.kill_fe_after_be_log_contains.is_some()
        || meta.kill_be_after_be_log_contains.is_some()
        || meta.terminal_snapshot_conflict_be_index.is_some()
        || !configured_query_lifecycle_faults(meta).is_empty()
        || meta.kill_query_at_lifecycle_phase.is_some()
        || meta.kill_be_at_lifecycle_phase.is_some();
    FaultStepGuard {
        server: armed.then_some(server),
        kind: FaultStepCleanupKind::QueryLifecycle,
        query_number,
        fallback_errors,
    }
}

pub(crate) fn has_fault(meta: &QueryMeta) -> bool {
    meta.cleanup_fault.is_some()
        || meta.kill_be_index.is_some()
        || meta.heartbeat_delay_ms.is_some()
        || meta.restart_be_delay_ms.is_some()
        || meta.kill_fe_after_mv_known_committed_before_projector_cas
        || meta
            .restart_be_after_establish_participation_index
            .is_some()
        || meta.cancel_query_after_be_log_contains.is_some()
        || meta.kill_fe_after_be_log_contains.is_some()
        || meta.kill_be_after_be_log_contains.is_some()
        || meta.terminal_snapshot_conflict_be_index.is_some()
        || !configured_query_lifecycle_faults(meta).is_empty()
        || meta.kill_query_at_lifecycle_phase.is_some()
        || meta.kill_be_at_lifecycle_phase.is_some()
}

pub(crate) fn has_client_query_cancellation(meta: &QueryMeta) -> bool {
    meta.cancel_query_after_be_log_contains.is_some()
        || meta.kill_query_at_lifecycle_phase.is_some()
}

pub(crate) fn configured_query_lifecycle_faults(
    meta: &QueryMeta,
) -> Vec<crate::types::QueryLifecycleFaultDirective> {
    if meta.query_lifecycle_faults.is_empty() {
        meta.query_lifecycle_fault.into_iter().collect()
    } else {
        meta.query_lifecycle_faults.clone()
    }
}

#[cfg(test)]
pub(crate) fn apply_pre_query(meta: &QueryMeta, server: &mut dyn TestClusterOwner) -> Result<()> {
    apply_pre_query_with_token(meta, server, None, None)
}
fn sleep_with_original_deadline(delay: Duration, deadline: Option<Instant>) -> Result<()> {
    if let Some(deadline) = deadline {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            bail!("pre-query original deadline expired");
        }
        sleep(delay.min(remaining));
        if Instant::now() >= deadline {
            bail!("pre-query delay reached the original deadline");
        }
    } else {
        sleep(delay);
    }
    Ok(())
}
pub(crate) fn apply_pre_query_with_token(
    meta: &QueryMeta,
    server: &mut dyn TestClusterOwner,
    token: Option<&str>,
    deadline: Option<Instant>,
) -> Result<()> {
    if let Some(kind) = &meta.cleanup_fault {
        server.arm_cleanup_fault(kind)?;
    }
    let fragment_fault_count = [
        meta.kill_be_index.is_some(),
        meta.kill_be_after_be_log_contains.is_some(),
    ]
    .into_iter()
    .filter(|configured| *configured)
    .count();
    if fragment_fault_count > 1 {
        bail!(
            "a SQL step may configure at most one fragment fault directive: kill_be_index or kill_be_after_be_log_contains"
        );
    }

    let lifecycle_fault_count = [
        meta.kill_fe_after_mv_known_committed_before_projector_cas,
        meta.restart_be_after_establish_participation_index
            .is_some(),
        meta.cancel_query_after_be_log_contains.is_some(),
        meta.kill_fe_after_be_log_contains.is_some(),
        meta.terminal_snapshot_conflict_be_index.is_some(),
        !configured_query_lifecycle_faults(meta).is_empty(),
        meta.kill_query_at_lifecycle_phase.is_some(),
        meta.kill_be_at_lifecycle_phase.is_some(),
    ]
    .into_iter()
    .filter(|configured| *configured)
    .count();
    // A terminal-retained BE kill is intentionally composable with one or
    // more owner-local RFO arms. The arms hold one participant's terminal
    // delivery open; the FE phase barrier then proves another participant is
    // already finalizing before the process death is released.
    let terminal_kill_and_rfo_compound = meta.kill_be_at_lifecycle_phase.is_some()
        && !configured_query_lifecycle_faults(meta).is_empty()
        && lifecycle_fault_count == 2;
    if lifecycle_fault_count > 1 && !terminal_kill_and_rfo_compound {
        bail!(
            "a SQL step may configure at most one query lifecycle fault directive; a terminal-retained BE kill may be combined with RFO terminal delivery arms"
        );
    }

    if meta.restart_be_delay_ms.is_some() && meta.kill_be_index.is_none() {
        bail!("restart_be_delay_ms requires kill_be_index so the runner knows which BE to restart");
    }

    if has_fault(meta) && !server.supports_fault_injection() {
        bail!(
            "fault injection directives require a mutable cross-process server handle; current server mode does not support fault injection"
        );
    }

    let be_count = server.be_count();
    for (name, index) in [
        (
            "restart_be_after_establish_participation_index",
            meta.restart_be_after_establish_participation_index,
        ),
        (
            "terminal_snapshot_conflict_be_index",
            meta.terminal_snapshot_conflict_be_index,
        ),
    ] {
        if let Some(index) = index
            && index >= be_count
        {
            bail!("{name} {index} is out of bounds for {be_count} BE(s)");
        }
    }
    for fault in configured_query_lifecycle_faults(meta) {
        if fault.be_index >= be_count {
            bail!(
                "query_lifecycle_fault {} BE index {} is out of bounds for {be_count} BE(s)",
                fault.kind.as_str(),
                fault.be_index
            );
        }
    }
    if let Some(fault) = &meta.kill_be_after_be_log_contains
        && fault.be_index >= be_count
    {
        bail!(
            "kill_be_after_be_log_contains BE index {} is out of bounds for {be_count} BE(s)",
            fault.be_index
        );
    }
    if let Some(fault) = meta.kill_be_at_lifecycle_phase
        && fault.be_index >= be_count
    {
        bail!(
            "kill_be_at_lifecycle_phase BE index {} is out of bounds for {be_count} BE(s)",
            fault.be_index
        );
    }

    if meta.kill_fe_after_mv_known_committed_before_projector_cas {
        server.arm_mv_known_committed_before_projector_cas()?;
    }
    if let Some(index) = meta.restart_be_after_establish_participation_index {
        // Armed through the generic lifecycle-fault hook rather than through a
        // dedicated harness method: the arm file, its token and its cleanup
        // are already the same for every kind, and a second bespoke method
        // would only duplicate them under a new name.
        match token {
            Some(token) => server.arm_selected_query_lifecycle_fault(
                index,
                RESTART_AFTER_ESTABLISH_PARTICIPATION,
                token,
            )?,
            None => {
                server.arm_query_lifecycle_fault(index, RESTART_AFTER_ESTABLISH_PARTICIPATION)?
            }
        }
    }
    if let Some(index) = meta.terminal_snapshot_conflict_be_index {
        server.arm_terminal_snapshot_conflict(index)?;
    }
    for fault in configured_query_lifecycle_faults(meta) {
        if fault.kind
            == novarocks_failpoint::QueryLifecycleFaultKind::MvContentTargetEnumerationClose
        {
            // The exact MV action belongs to the selected FE role grant.
            continue;
        }
        match token {
            Some(token) => server.arm_selected_query_lifecycle_fault(
                fault.be_index,
                fault.kind.as_str(),
                token,
            )?,
            None => server.arm_query_lifecycle_fault(fault.be_index, fault.kind.as_str())?,
        }
    }
    if let Some(phase) = meta.kill_query_at_lifecycle_phase {
        server.arm_kill_query_at_lifecycle_phase(phase)?;
    }
    if let Some(fault) = meta.kill_be_at_lifecycle_phase {
        server.arm_be_kill_at_lifecycle_phase(fault.phase)?;
    }

    if let Some(index) = meta.kill_be_index {
        server.kill_be(index)?;
        if let Some(delay_ms) = meta.restart_be_delay_ms {
            sleep_with_original_deadline(Duration::from_millis(delay_ms), deadline)?;
            server.restart_be(index)?;
        }
    }

    if let Some(delay_ms) = meta.heartbeat_delay_ms {
        sleep_with_original_deadline(Duration::from_millis(delay_ms), deadline)?;
    }

    Ok(())
}

pub(crate) fn execute_with_post_fragment_start_fault<T, F>(
    meta: &QueryMeta,
    server: &Arc<Mutex<Box<dyn TestClusterOwner>>>,
    query_cancel: Option<QueryCancelSlot>,
    shared_deadline: Option<Instant>,
    execute_query: F,
) -> Result<T>
where
    F: FnOnce() -> T,
{
    #[derive(Clone)]
    enum PostQueryFault {
        KillCoordinatorAfterMvKnownCommittedBeforeProjectorCas,
        RestartBackendAfterEstablishParticipation(usize),
        KillCoordinatorAfterBeLogContains {
            pattern: String,
        },
        KillBackendAfterBeLogContains {
            index: usize,
            pattern: String,
        },
        CancelQueryAfterBeLogContains {
            pattern: String,
            cancel: QueryCancelSlot,
        },
        CancelQueryAtLifecyclePhase {
            phase: crate::types::QueryLifecyclePhase,
            cancel: QueryCancelSlot,
        },
        KillBackendAtLifecyclePhase {
            index: usize,
            phase: crate::types::QueryLifecyclePhase,
        },
    }

    enum FaultBaseline {
        BackendInit {
            index: usize,
            token: String,
            process_id: novarocks_cluster_types::WorkerProcessId,
            /// The token-scoped rendezvous marker of this fault's protocol.
            marker: &'static str,
        },
        CoordinatorPhase {
            phase: crate::types::QueryLifecyclePhase,
            marker_count: u64,
        },
        MvKnownCommittedBeforeProjectorCas {
            marker_count: u64,
        },
        BeLogPattern {
            pattern: String,
            counts: Vec<usize>,
        },
        /// A pattern that must appear on one named backend.
        ///
        /// A kill aimed at one process has to wait for that process to reach
        /// the named point. Accepting the line from any backend would let the
        /// kill land on a backend the attempt had not reached yet, which
        /// proves nothing about losing a running participant.
        BeLogPatternOnBackend {
            index: usize,
            pattern: String,
            count: usize,
        },
    }

    let faults = [
        meta.kill_fe_after_mv_known_committed_before_projector_cas
            .then_some(PostQueryFault::KillCoordinatorAfterMvKnownCommittedBeforeProjectorCas),
        meta.restart_be_after_establish_participation_index
            .map(PostQueryFault::RestartBackendAfterEstablishParticipation),
        meta.kill_fe_after_be_log_contains
            .as_deref()
            .map(|pattern| PostQueryFault::KillCoordinatorAfterBeLogContains {
                pattern: pattern.to_string(),
            }),
        meta.kill_be_after_be_log_contains.as_ref().map(|fault| {
            PostQueryFault::KillBackendAfterBeLogContains {
                index: fault.be_index,
                pattern: fault.pattern.clone(),
            }
        }),
        meta.cancel_query_after_be_log_contains
            .as_deref()
            .map(|pattern| {
                query_cancel.as_ref().cloned()
                .map(|cancel| PostQueryFault::CancelQueryAfterBeLogContains {
                    pattern: pattern.to_string(), cancel,
                })
                .ok_or_else(|| anyhow::anyhow!(
                    "cancel_query_after_be_log_contains requires the target client query cancellation slot"
                ))
            })
            .transpose()?,
        meta.kill_query_at_lifecycle_phase
            .map(|phase| {
                query_cancel.as_ref().cloned()
                    .map(|cancel| PostQueryFault::CancelQueryAtLifecyclePhase {
                        phase, cancel,
                    })
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "kill_query_at_lifecycle_phase requires the target client query cancellation slot"
                        )
                    })
            })
            .transpose()?,
        meta.kill_be_at_lifecycle_phase
            .map(|fault| PostQueryFault::KillBackendAtLifecyclePhase {
                index: fault.be_index,
                phase: fault.phase,
            }),
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>();
    let [fault] = faults.as_slice() else {
        if faults.is_empty() {
            return Ok(execute_query());
        }
        bail!("a SQL step may configure at most one post-query lifecycle fault");
    };
    let fault = fault.clone();
    let baseline = {
        let server = server
            .lock()
            .map_err(|_| anyhow::anyhow!("server handle mutex is poisoned"))?;
        if !server.supports_fault_injection() {
            bail!("post-query faults require a mutable cross-process server handle");
        }
        match fault.clone() {
            PostQueryFault::KillBackendAfterBeLogContains { index, .. }
                if index >= server.be_count() =>
            {
                bail!(
                    "post-query fault index {index} is out of bounds for {} BE(s)",
                    server.be_count()
                );
            }
            PostQueryFault::KillBackendAfterBeLogContains { index, pattern } => {
                FaultBaseline::BeLogPatternOnBackend {
                    count: server.be_log_count(index, &pattern)?,
                    index,
                    pattern,
                }
            }
            PostQueryFault::CancelQueryAfterBeLogContains { pattern, .. }
            | PostQueryFault::KillCoordinatorAfterBeLogContains { pattern } => {
                let counts = (0..server.be_count())
                    .map(|index| server.be_log_count(index, &pattern))
                    .collect::<Result<Vec<_>>>()?;
                FaultBaseline::BeLogPattern { pattern, counts }
            }
            PostQueryFault::RestartBackendAfterEstablishParticipation(index) => {
                if index >= server.be_count() {
                    bail!(
                        "post-query fault index {index} is out of bounds for {} BE(s)",
                        server.be_count()
                    );
                }
                FaultBaseline::BackendInit {
                    index,
                    token: server
                        .armed_query_lifecycle_fault_token(
                            index,
                            RESTART_AFTER_ESTABLISH_PARTICIPATION,
                        )?
                        .context("restart-after-EstablishParticipation fault has no armed token")?,
                    // The harness already parses it: a process identity crosses
                    // this boundary as a type, not as text to re-parse.
                    process_id: server.worker_process_id(index)?,
                    marker: PARTICIPATION_ESTABLISH_OBSERVED,
                }
            }
            PostQueryFault::CancelQueryAtLifecyclePhase { phase, .. }
            | PostQueryFault::KillBackendAtLifecyclePhase { phase, .. } => {
                FaultBaseline::CoordinatorPhase {
                    phase,
                    marker_count: lifecycle_phase_marker_count(&server.fe_log_contents()?, phase)?
                        as u64,
                }
            }
            PostQueryFault::KillCoordinatorAfterMvKnownCommittedBeforeProjectorCas => {
                FaultBaseline::MvKnownCommittedBeforeProjectorCas {
                    marker_count: server
                        .fe_log_count(novarocks_failpoint::observation_marker::MV_PROJECTOR_PHASE)?
                        as u64,
                }
            }
        }
    };
    let restart_rendezvous = match (&fault, &baseline) {
        (
            PostQueryFault::RestartBackendAfterEstablishParticipation(_),
            FaultBaseline::BackendInit { token, .. },
        ) => Some(RestartAfterEstablishRendezvous::bind(token)?),
        _ => None,
    };
    let restart_rendezvous_cancel = restart_rendezvous
        .as_ref()
        .map(|rendezvous| rendezvous.path.clone());
    let fault_state = Arc::new(ActiveQueryFaultState::new());
    let worker_server = Arc::clone(server);
    let worker_fault_state = Arc::clone(&fault_state);
    let worker = thread::spawn(move || -> Result<()> {
        let deadline =
            shared_deadline.unwrap_or_else(|| Instant::now() + POST_FRAGMENT_START_TIMEOUT);
        let mut deadline_cancel_sent = false;
        let mut restart_rendezvous_stream = None;
        loop {
            if Instant::now() >= deadline {
                let server = worker_server
                    .lock()
                    .map_err(|_| anyhow::anyhow!("server handle mutex is poisoned"))?;
                let fe = server.fe_log_contents().unwrap_or_default();
                let bes = (0..server.be_count())
                    .map(|index| server.be_log_contents(index).unwrap_or_default())
                    .collect::<Vec<_>>();
                bail!(
                    "timed out waiting for post-query fault marker; fe_tail={:?}; be_tails={:?}",
                    log_tail(&fe),
                    bes.iter().map(|log| log_tail(log)).collect::<Vec<_>>()
                );
            }
            maybe_cancel_query_near_deadline(
                &worker_server,
                &worker_fault_state,
                query_cancel.as_ref(),
                deadline,
                &mut deadline_cancel_sent,
            )?;
            let ready = if let Some(rendezvous) = restart_rendezvous.as_ref() {
                match rendezvous.wait_for_trigger(deadline)? {
                    Some(stream) => {
                        restart_rendezvous_stream = Some(stream);
                        true
                    }
                    None => bail!("query completed before the establish-before-restart rendezvous"),
                }
            } else {
                let server = worker_server
                    .lock()
                    .map_err(|_| anyhow::anyhow!("server handle mutex is poisoned"))?;
                match &baseline {
                    FaultBaseline::BackendInit {
                        index,
                        token,
                        marker,
                        ..
                    } => server.be_log_contents(*index)?.lines().any(|line| {
                        line.contains(marker) && line.contains(&format!("token={token}"))
                    }),
                    FaultBaseline::CoordinatorPhase {
                        phase,
                        marker_count,
                    } => {
                        lifecycle_phase_marker_count(&server.fe_log_contents()?, *phase)?
                            > *marker_count as usize
                    }
                    FaultBaseline::MvKnownCommittedBeforeProjectorCas { marker_count } => {
                        server.fe_log_count(
                            novarocks_failpoint::observation_marker::MV_PROJECTOR_PHASE,
                        )? > *marker_count as usize
                    }
                    FaultBaseline::BeLogPatternOnBackend {
                        index,
                        pattern,
                        count,
                    } => server.be_log_count(*index, pattern)? > *count,
                    FaultBaseline::BeLogPattern { pattern, counts } => (0..server.be_count())
                        .zip(counts)
                        .map(|(index, baseline)| {
                            server
                                .be_log_count(index, pattern)
                                .map(|current| current > *baseline)
                        })
                        .collect::<Result<Vec<_>>>()?
                        .into_iter()
                        .any(|ready| ready),
                }
            };
            if ready {
                if !worker_fault_state.claim_fault() {
                    bail!(
                        "query completed before the post-query fault could claim its marker barrier"
                    );
                }
                let restart_marker = if let FaultBaseline::BackendInit {
                    index,
                    token,
                    marker,
                    ..
                } = &baseline
                {
                    Some(wait_for_restart_marker(
                        &worker_server,
                        *index,
                        token,
                        marker,
                        deadline,
                        || {
                            maybe_cancel_query_near_deadline(
                                &worker_server,
                                &worker_fault_state,
                                query_cancel.as_ref(),
                                deadline,
                                &mut deadline_cancel_sent,
                            )?;
                            Ok(worker_fault_state.query_is_done())
                        },
                    )?)
                } else {
                    None
                };
                let mut server = worker_server
                    .lock()
                    .map_err(|_| anyhow::anyhow!("server handle mutex is poisoned"))?;
                let mut evidence_execution = match (&baseline, &fault) {
                    (
                        FaultBaseline::CoordinatorPhase {
                            phase,
                            marker_count,
                        },
                        PostQueryFault::CancelQueryAtLifecyclePhase { .. }
                        | PostQueryFault::KillBackendAtLifecyclePhase { .. },
                    ) => fresh_lifecycle_phase_execution(
                        &server.fe_log_contents()?,
                        *marker_count as usize,
                        *phase,
                    )?,
                    _ => None,
                };
                let action_result = (|| -> Result<()> {
                    match fault.clone() {
                        PostQueryFault::RestartBackendAfterEstablishParticipation(index) => {
                            if worker_fault_state.query_is_done() {
                                bail!("query completed before backend restart");
                            }
                            let FaultBaseline::BackendInit {
                                token,
                                process_id,
                                marker,
                                ..
                            } = &baseline
                            else {
                                unreachable!("BE restart fault has BackendInit baseline")
                            };
                            evidence_execution = Some(restart_backend_and_prove_no_restore(
                                &mut **server,
                                index,
                                token,
                                *process_id,
                                marker,
                                restart_marker
                                    .as_deref()
                                    .expect("restart marker was awaited"),
                                TASK_RESTART_CONTRACT,
                                deadline,
                            )?);
                        }
                        PostQueryFault::CancelQueryAfterBeLogContains { cancel, .. } => {
                            cancel.cancel_until(deadline)?
                        }
                        PostQueryFault::CancelQueryAtLifecyclePhase { phase, cancel } => {
                            cancel.cancel_until(deadline)?;
                            server.release_query_lifecycle_phase_fault(phase)?;
                        }
                        PostQueryFault::KillBackendAfterBeLogContains { index, .. } => {
                            server.kill_be(index)?
                        }
                        PostQueryFault::KillCoordinatorAfterBeLogContains { .. } => {
                            // The coordinator dies and nothing replaces it, so
                            // every backend has to reach its own conclusion
                            // from the query execution lease running out. The
                            // step's own BE-log directives are what assert
                            // that; this action only removes the coordinator
                            // and puts a coordinator back for the next step.
                            server.kill_fe()?;
                            server.clear_query_lifecycle_faults()?;
                            server.restart_fe_until(deadline)?;
                        }
                        PostQueryFault::KillCoordinatorAfterMvKnownCommittedBeforeProjectorCas => {
                            println!(
                                "MV known-committed projector barrier PASS: lake package observed, projector CAS not entered"
                            );
                            server.kill_fe()?;
                            server.clear_query_lifecycle_faults()?;
                            server.restart_fe_until(deadline)?;
                        }
                        PostQueryFault::KillBackendAtLifecyclePhase { index, phase } => {
                            server.kill_be(index)?;
                            server.release_be_kill_at_lifecycle_phase(phase)?;
                            // This fault proves convergence against the
                            // generation that died; restore the runner-owned
                            // backend before the next SQL step so a later
                            // case observes a healthy 1FE+3BE topology.
                            server.restart_be_until(index, deadline)?;
                        }
                    }
                    Ok(())
                })();
                if let Err(error) = action_result {
                    let fe = server.fe_log_contents().unwrap_or_default();
                    let bes = (0..server.be_count())
                        .map(|index| server.be_log_contents(index).unwrap_or_default())
                        .collect::<Vec<_>>();
                    bail!(
                        "post-query fault action failed within 30s deadline: {error:#}; fe_tail={:?}; be_tails={:?}",
                        log_tail(&fe),
                        bes.iter().map(|log| log_tail(log)).collect::<Vec<_>>()
                    );
                }
                // The BE is deliberately parked in its Establish handler
                // until the runner completes this action. Dropping the socket
                // only afterwards acknowledges that causal boundary.
                drop(restart_rendezvous_stream.take());
                if matches!(
                    &fault,
                    PostQueryFault::CancelQueryAfterBeLogContains { .. }
                        | PostQueryFault::CancelQueryAtLifecyclePhase { .. }
                        | PostQueryFault::KillCoordinatorAfterBeLogContains { .. }
                ) {
                    deadline_cancel_sent = true;
                }
                drop(server);
                loop {
                    if worker_fault_state.query_is_done() {
                        return Ok(());
                    }
                    if Instant::now() >= deadline {
                        if worker_fault_state.query_is_done() {
                            return Ok(());
                        }
                        let server = worker_server
                            .lock()
                            .map_err(|_| anyhow::anyhow!("server handle mutex is poisoned"))?;
                        let fe = server.fe_log_contents().unwrap_or_default();
                        let bes = (0..server.be_count())
                            .map(|index| server.be_log_contents(index).unwrap_or_default())
                            .collect::<Vec<_>>();
                        bail!(
                            "post-query lifecycle deadline expired before query completion and required terminal cleanup evidence: query_done={} execution_id={:?}; fe_tail={:?}; be_tails={:?}",
                            worker_fault_state.query_is_done(),
                            evidence_execution,
                            log_tail(&fe),
                            bes.iter().map(|log| log_tail(log)).collect::<Vec<_>>()
                        );
                    }
                    maybe_cancel_query_near_deadline(
                        &worker_server,
                        &worker_fault_state,
                        query_cancel.as_ref(),
                        deadline,
                        &mut deadline_cancel_sent,
                    )?;
                    sleep(POST_FRAGMENT_START_POLL_INTERVAL);
                }
            }
            if worker_fault_state.query_is_done() {
                bail!("query completed before the post-query marker barrier was reached");
            }
            sleep(POST_FRAGMENT_START_POLL_INTERVAL);
        }
    });

    let query_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(execute_query));
    fault_state.mark_query_done();
    if let Some(path) = restart_rendezvous_cancel.as_deref() {
        RestartAfterEstablishRendezvous::cancel_path(path);
    }
    let worker_result = worker
        .join()
        .map_err(|_| anyhow::anyhow!("post-fragment-start fault worker panicked"));
    match query_result {
        Ok(query_result) => {
            worker_result??;
            Ok(query_result)
        }
        Err(panic) => {
            if let Ok(Err(error)) = worker_result {
                eprintln!(
                    "post-fragment-start fault worker stopped while query panicked: {error:#}"
                );
            }
            std::panic::resume_unwind(panic)
        }
    }
}

fn maybe_cancel_query_near_deadline(
    server: &Arc<Mutex<Box<dyn TestClusterOwner>>>,
    fault_state: &ActiveQueryFaultState,
    query_cancel: Option<&QueryCancelSlot>,
    deadline: Instant,
    cancel_sent: &mut bool,
) -> Result<()> {
    #[cfg(not(test))]
    const DEADLINE_CANCEL_RESERVE: Duration = Duration::from_secs(1);
    #[cfg(test)]
    const DEADLINE_CANCEL_RESERVE: Duration = Duration::from_millis(100);
    if *cancel_sent
        || fault_state.query_is_done()
        || deadline.saturating_duration_since(Instant::now()) > DEADLINE_CANCEL_RESERVE
    {
        return Ok(());
    }
    let Some(cancel) = query_cancel else {
        return Ok(());
    };
    match cancel.try_cancel_until(deadline) {
        Ok(false) => return Ok(()),
        Ok(true) => {}
        Err(error) => {
            let server = server
                .lock()
                .map_err(|_| anyhow::anyhow!("server handle mutex is poisoned"))?;
            let fe = server.fe_log_contents().unwrap_or_default();
            let bes = (0..server.be_count())
                .map(|index| server.be_log_contents(index).unwrap_or_default())
                .collect::<Vec<_>>();
            bail!(
                "cancel target client query before shared fault deadline failed: {error:#}; fe_tail={:?}; be_tails={:?}",
                log_tail(&fe),
                bes.iter().map(|log| log_tail(log)).collect::<Vec<_>>()
            );
        }
    }
    *cancel_sent = true;
    Ok(())
}

fn lifecycle_phase_marker_count(
    log: &str,
    phase: crate::types::QueryLifecyclePhase,
) -> Result<usize> {
    let markers = log
        .lines()
        .filter(|line| line.contains("NOVAROCKS_QUERY_LIFECYCLE_PHASE"))
        .filter(|line| {
            marker_field(line, "phase").as_deref() == Some(phase.as_str())
                && marker_field(line, "action").as_deref() == Some(LIFECYCLE_PHASE_ACTION)
        })
        .collect::<Vec<_>>();
    if markers
        .iter()
        .any(|line| marker_field(line, "token").is_none())
    {
        bail!("lifecycle phase marker has no token: {markers:?}");
    }
    Ok(markers.len())
}

fn fresh_lifecycle_phase_execution(
    log: &str,
    baseline: usize,
    phase: crate::types::QueryLifecyclePhase,
) -> Result<Option<String>> {
    let executions = log
        .lines()
        .filter(|line| line.contains("NOVAROCKS_QUERY_LIFECYCLE_PHASE"))
        .filter(|line| {
            marker_field(line, "phase").as_deref() == Some(phase.as_str())
                && marker_field(line, "action").as_deref() == Some(LIFECYCLE_PHASE_ACTION)
        })
        .skip(baseline)
        .filter_map(|line| marker_field(line, "execution_id"))
        .collect::<Vec<_>>();
    let Some(first) = executions.first() else {
        return Ok(None);
    };
    if executions.iter().any(|execution| execution != first) {
        bail!("fresh lifecycle phase markers span multiple executions: {executions:?}");
    }
    Ok(Some(first.clone()))
}

/// The socket arrival precedes asynchronous durable-log ingestion. Wait for
/// the exact marker without holding the role owner across cancellation or sleep.
fn wait_for_restart_marker(
    server: &Arc<Mutex<Box<dyn TestClusterOwner>>>,
    index: usize,
    token: &str,
    marker: &str,
    deadline: Instant,
    mut cancelled: impl FnMut() -> Result<bool>,
) -> Result<String> {
    loop {
        if cancelled()? {
            bail!("query completed before the durable restart marker was observed");
        }
        if Instant::now() >= deadline {
            bail!(
                "original deadline expired waiting for {marker} for token={token} on BE[{index}]"
            );
        }
        let observed = {
            let server = server
                .lock()
                .map_err(|_| anyhow::anyhow!("server handle mutex is poisoned"))?;
            server.be_current_live_log_line(index, &|line| {
                line.contains(marker) && marker_field(line, "token").as_deref() == Some(token)
            })?
        };
        if cancelled()? {
            bail!("query completed before the durable restart marker was observed");
        }
        let now = Instant::now();
        if now >= deadline {
            bail!(
                "original deadline expired waiting for {marker} for token={token} on BE[{index}]"
            );
        }
        if let Some(line) = observed {
            return Ok(line);
        }
        sleep(
            deadline
                .saturating_duration_since(now)
                .min(POST_FRAGMENT_START_POLL_INTERVAL),
        );
    }
}

/// Replaces one backend process at its rendezvous and proves the fresh
/// process did not resume the attempt the old one was holding.
///
/// The rendezvous marker is read for both the execution identity and the
/// process identity the backend itself reported, and that identity is checked
/// against the membership owner's before anything is killed: a proof built on
/// a marker from a different process would prove nothing about this one.
/// Returns the old execution id, which the caller keeps as its evidence
/// anchor.
fn restart_backend_and_prove_no_restore(
    server: &mut dyn TestClusterOwner,
    index: usize,
    token: &str,
    process_id: novarocks_cluster_types::WorkerProcessId,
    marker: &'static str,
    rendezvous: &str,
    contract: RestartNonRestoreContract,
    deadline: Instant,
) -> Result<String> {
    if !rendezvous.contains(marker) || marker_field(rendezvous, "token").as_deref() != Some(token) {
        bail!("restart marker does not identify the exact token on BE[{index}]");
    }
    let old_execution = marker_field(rendezvous, "execution_id")
        .context("restart marker is missing execution_id")?;
    let observed_process_id = marker_field(rendezvous, "process_id")
        .context("restart marker is missing process_id")?
        .parse::<novarocks_cluster_types::WorkerProcessId>()
        .context("restart marker has invalid process_id")?;
    if observed_process_id != process_id {
        bail!(
            "restart marker process identity differs from SHOW BACKENDS: expected={process_id} observed={observed_process_id}"
        );
    }
    if Instant::now() >= deadline {
        bail!("original deadline expired before backend restart");
    }
    server.restart_be_until(index, deadline)?;
    let new_process_id = server.worker_process_id(index)?;
    if new_process_id == process_id {
        bail!(
            "BE[{index}] restart did not replace process identity: old={process_id} new={new_process_id}"
        );
    }
    let new_log = server.be_current_log_contents(index)?;
    validate_restarted_process_has_no_attempt_evidence(
        &new_log,
        &old_execution,
        process_id,
        new_process_id,
        contract,
    )?;
    println!(
        "query lifecycle BE restart proof PASS: kind={} backend_index={index} old_process_id={process_id} new_process_id={new_process_id} token={token} old_execution={old_execution} no_old_execution_restored=true",
        contract.kind
    );
    Ok(old_execution)
}

fn validate_restarted_process_has_no_attempt_evidence(
    new_log: &str,
    old_execution: &str,
    old_process_id: novarocks_cluster_types::WorkerProcessId,
    new_process_id: novarocks_cluster_types::WorkerProcessId,
    contract: RestartNonRestoreContract,
) -> Result<()> {
    if old_process_id == new_process_id {
        bail!(
            "restarted BE retained process identity {old_process_id} instead of receiving a new WorkerProcessId"
        );
    }
    for forbidden in contract.forbidden {
        if new_log.lines().any(|line| {
            line.contains(forbidden)
                && marker_field(line, "execution_id").as_deref() == Some(old_execution)
        }) {
            bail!(
                "BE process_id={new_process_id} restored old execution {old_execution}: found {forbidden}"
            );
        }
    }
    if new_log.lines().any(|line| {
        novarocks_failpoint::observation_marker::markers()
            .iter()
            .any(|marker| contract.families.contains(&marker.family) && line.contains(marker.name))
            && marker_field(line, contract.identity_field).as_deref()
                == Some(old_process_id.to_string().as_str())
    }) {
        bail!("restarted BE emitted lifecycle evidence with retired process_id={old_process_id}");
    }
    Ok(())
}

fn log_tail(log: &str) -> String {
    log.lines()
        .rev()
        .take(40)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect::<Vec<_>>()
        .join("\n")
}

fn marker_field(line: &str, name: &str) -> Option<String> {
    let prefix = format!("{name}=");
    line.split_ascii_whitespace()
        .find_map(|field| field.strip_prefix(&prefix).map(ToOwned::to_owned))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Condvar, Mutex};

    #[derive(Default)]
    struct RecordingServerHandle {
        events: Vec<String>,
    }

    impl TestClusterOwner for RecordingServerHandle {
        fn target_host(&self) -> Option<&str> {
            None
        }

        fn target_port(&self) -> Option<u16> {
            None
        }

        fn supports_fault_injection(&self) -> bool {
            true
        }

        fn be_count(&self) -> usize {
            3
        }

        fn kill_be(&mut self, index: usize) -> Result<()> {
            self.events.push(format!("kill:{index}"));
            Ok(())
        }

        fn restart_be(&mut self, index: usize) -> Result<()> {
            self.events.push(format!("restart:{index}"));
            Ok(())
        }

        fn arm_query_lifecycle_fault(&mut self, index: usize, kind: &'static str) -> Result<()> {
            self.events.push(format!("arm-rfo-8r2:{kind}:{index}"));
            Ok(())
        }

        fn arm_kill_query_at_lifecycle_phase(
            &mut self,
            phase: crate::types::QueryLifecyclePhase,
        ) -> Result<()> {
            self.events
                .push(format!("arm-kill-query-phase:{}", phase.as_str()));
            Ok(())
        }

        fn arm_be_kill_at_lifecycle_phase(
            &mut self,
            phase: crate::types::QueryLifecyclePhase,
        ) -> Result<()> {
            self.events
                .push(format!("arm-be-kill-phase:{}", phase.as_str()));
            Ok(())
        }
    }

    struct FailingCleanupServer(Arc<Mutex<Vec<&'static str>>>);

    impl TestClusterOwner for FailingCleanupServer {
        fn target_host(&self) -> Option<&str> {
            None
        }
        fn target_port(&self) -> Option<u16> {
            None
        }
        fn clear_query_lifecycle_faults(&mut self) -> Result<()> {
            self.0.lock().unwrap().push("lifecycle");
            bail!("original role controller close failed")
        }
        fn clear_cleanup_faults(&mut self) -> Result<()> {
            self.0.lock().unwrap().push("connector");
            bail!("cleanup permission retirement failed")
        }
    }

    fn failing_cleanup_guards() -> (
        FaultStepGuard,
        FaultStepGuard,
        FaultStepCleanupErrors,
        Arc<Mutex<Vec<&'static str>>>,
    ) {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let server: Arc<Mutex<Box<dyn TestClusterOwner>>> =
            Arc::new(Mutex::new(Box::new(FailingCleanupServer(calls.clone()))));
        let errors = FaultStepCleanupErrors::default();
        let meta = QueryMeta {
            restart_be_after_establish_participation_index: Some(0),
            ..QueryMeta::default()
        };
        let lifecycle = query_lifecycle_fault_step_guard(&meta, server.clone(), 7, errors.clone());
        // The cleanup directive's parsed value is irrelevant to ending the
        // already armed permission; use the exact owner guard directly.
        let cleanup = FaultStepGuard {
            server: Some(server),
            kind: FaultStepCleanupKind::ConnectorCleanup,
            query_number: 7,
            fallback_errors: errors.clone(),
        };
        (lifecycle, cleanup, errors, calls)
    }

    #[test]
    fn explicit_fault_step_settlement_preserves_both_owner_failures_once() {
        let (lifecycle, cleanup, errors, calls) = failing_cleanup_guards();
        let results = [lifecycle.finish(), cleanup.finish()];
        assert!(
            format!("{:#}", results[0].as_ref().unwrap_err())
                .contains("original role controller close failed")
        );
        assert!(
            format!("{:#}", results[1].as_ref().unwrap_err())
                .contains("cleanup permission retirement failed")
        );
        assert_eq!(*calls.lock().unwrap(), ["lifecycle", "connector"]);
        assert!(
            errors.take().is_empty(),
            "explicit errors must not be duplicated by Drop"
        );
    }

    #[test]
    fn early_step_exit_retains_cleanup_errors_for_case_verdict() {
        let (lifecycle, cleanup, errors, calls) = failing_cleanup_guards();
        drop(lifecycle);
        drop(cleanup);
        let failures = errors.take();
        assert_eq!(*calls.lock().unwrap(), ["lifecycle", "connector"]);
        assert_eq!(failures.len(), 2);
        assert!(failures.iter().all(|(query, _)| *query == 7));
        assert!(
            failures[0]
                .1
                .contains("original role controller close failed")
        );
        assert!(
            failures[1]
                .1
                .contains("cleanup permission retirement failed")
        );
        assert!(errors.take().is_empty());
    }

    #[test]
    fn has_fault_detects_any_fault_directive() {
        assert!(!has_fault(&QueryMeta::default()));
        assert!(has_fault(&QueryMeta {
            heartbeat_delay_ms: Some(0),
            ..QueryMeta::default()
        }));
    }

    #[test]
    fn restart_delay_without_kill_is_rejected() {
        let meta = QueryMeta {
            restart_be_delay_ms: Some(0),
            ..QueryMeta::default()
        };
        let mut server = RecordingServerHandle::default();

        let err = apply_pre_query(&meta, &mut server).expect_err("restart without kill");

        assert!(
            err.to_string()
                .contains("restart_be_delay_ms requires kill_be_index"),
            "unexpected error: {err}"
        );
        assert!(server.events.is_empty());
    }

    #[test]
    fn unsupported_server_mode_rejects_fault_directives() {
        struct UnsupportedServerHandle;

        impl TestClusterOwner for UnsupportedServerHandle {
            fn target_host(&self) -> Option<&str> {
                None
            }

            fn target_port(&self) -> Option<u16> {
                None
            }
        }

        let meta = QueryMeta {
            heartbeat_delay_ms: Some(0),
            ..QueryMeta::default()
        };
        let mut server = UnsupportedServerHandle;

        let err = apply_pre_query(&meta, &mut server).expect_err("unsupported server mode");

        assert!(
            err.to_string()
                .contains("require a mutable cross-process server handle"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn lifecycle_fault_directives_require_cross_process_mode() {
        struct UnsupportedServerHandle;

        impl TestClusterOwner for UnsupportedServerHandle {
            fn target_host(&self) -> Option<&str> {
                None
            }

            fn target_port(&self) -> Option<u16> {
                None
            }
        }

        for meta in [
            QueryMeta {
                restart_be_after_establish_participation_index: Some(0),
                ..QueryMeta::default()
            },
            QueryMeta {
                terminal_snapshot_conflict_be_index: Some(0),
                ..QueryMeta::default()
            },
            QueryMeta {
                kill_query_at_lifecycle_phase: Some(crate::types::QueryLifecyclePhase::Staged),
                ..QueryMeta::default()
            },
            QueryMeta {
                kill_be_at_lifecycle_phase: Some(crate::types::KillBeAtLifecyclePhaseDirective {
                    be_index: 0,
                    phase: crate::types::QueryLifecyclePhase::TerminalRetained,
                }),
                ..QueryMeta::default()
            },
        ] {
            let mut server = UnsupportedServerHandle;
            let error = apply_pre_query(&meta, &mut server)
                .expect_err("lifecycle faults must reject non-cross-process mode");
            assert!(
                error
                    .to_string()
                    .contains("require a mutable cross-process server handle"),
                "unexpected error: {error}"
            );
        }
    }

    #[test]
    fn lifecycle_fault_directives_reject_mutually_exclusive_faults_before_mutation() {
        let mut server = RecordingServerHandle::default();
        let meta = QueryMeta {
            terminal_snapshot_conflict_be_index: Some(0),
            kill_query_at_lifecycle_phase: Some(crate::types::QueryLifecyclePhase::Staged),
            ..QueryMeta::default()
        };

        let error = apply_pre_query(&meta, &mut server)
            .expect_err("one step may arm only one lifecycle failure");

        assert!(
            error
                .to_string()
                .contains("at most one query lifecycle fault directive"),
            "unexpected error: {error}"
        );
        assert!(server.events.is_empty());
    }

    #[test]
    fn lifecycle_fault_directives_validate_counts_and_backend_indices() {
        struct ThreeBackendServer;

        impl TestClusterOwner for ThreeBackendServer {
            fn target_host(&self) -> Option<&str> {
                None
            }

            fn target_port(&self) -> Option<u16> {
                None
            }

            fn supports_fault_injection(&self) -> bool {
                true
            }

            fn be_count(&self) -> usize {
                3
            }
        }

        let meta = QueryMeta {
            terminal_snapshot_conflict_be_index: Some(3),
            ..QueryMeta::default()
        };
        let mut server = ThreeBackendServer;
        let error = apply_pre_query(&meta, &mut server)
            .expect_err("invalid lifecycle fault target must fail");
        let expected = "terminal_snapshot_conflict_be_index 3 is out of bounds for 3 BE(s)";
        assert!(
            error.to_string().contains(expected),
            "expected {expected:?}, got {error:#}"
        );
    }

    #[test]
    fn lifecycle_fault_directives_arm_tokenized_cluster_hooks() {
        for (meta, expected_event) in [
            (
                QueryMeta {
                    kill_query_at_lifecycle_phase: Some(
                        crate::types::QueryLifecyclePhase::Starting,
                    ),
                    ..QueryMeta::default()
                },
                "arm-kill-query-phase:starting",
            ),
            (
                QueryMeta {
                    kill_be_at_lifecycle_phase: Some(
                        crate::types::KillBeAtLifecyclePhaseDirective {
                            be_index: 2,
                            phase: crate::types::QueryLifecyclePhase::TerminalRetained,
                        },
                    ),
                    ..QueryMeta::default()
                },
                "arm-be-kill-phase:terminal-retained",
            ),
        ] {
            let mut server = RecordingServerHandle::default();
            apply_pre_query(&meta, &mut server).expect("arm lifecycle hook");
            assert_eq!(server.events, vec![expected_event]);
        }
    }

    #[test]
    fn rfo_8r2_fault_directives_arm_every_configured_hook() {
        let mut server = RecordingServerHandle::default();
        let meta = QueryMeta {
            query_lifecycle_fault: Some(crate::types::QueryLifecycleFaultDirective {
                kind: crate::types::QueryLifecycleFaultKind::RuntimeFilterContributionAckDrop,
                be_index: 1,
            }),
            query_lifecycle_faults: vec![
                crate::types::QueryLifecycleFaultDirective {
                    kind: crate::types::QueryLifecycleFaultKind::RuntimeFilterContributionAckDrop,
                    be_index: 1,
                },
                crate::types::QueryLifecycleFaultDirective {
                    kind: crate::types::QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop,
                    be_index: 1,
                },
            ],
            ..QueryMeta::default()
        };

        apply_pre_query(&meta, &mut server).expect("arm all RFO-8R2 faults");

        assert_eq!(
            server.events,
            vec![
                "arm-rfo-8r2:runtime-filter-contribution-ack-drop:1",
                "arm-rfo-8r2:task-update-terminal-ack-drop:1",
            ]
        );
    }

    #[test]
    fn kill_and_restart_target_same_be() {
        let meta = QueryMeta {
            kill_be_index: Some(2),
            restart_be_delay_ms: Some(0),
            ..QueryMeta::default()
        };
        let mut server = RecordingServerHandle::default();

        apply_pre_query(&meta, &mut server).expect("apply fault");

        assert_eq!(server.events, vec!["kill:2", "restart:2"]);
    }

    #[test]
    fn multiple_fragment_faults_are_rejected_before_mutating_the_cluster() {
        let meta = QueryMeta {
            kill_be_index: Some(0),
            kill_be_after_be_log_contains: Some(crate::types::KillBeAfterBeLogDirective {
                be_index: 1,
                pattern: novarocks_failpoint::observation_marker::TASK_CREATE_APPLIED.to_string(),
            }),
            ..QueryMeta::default()
        };
        let mut server = RecordingServerHandle::default();

        let error = apply_pre_query(&meta, &mut server)
            .expect_err("a step must select exactly one fragment fault");

        assert!(
            error
                .to_string()
                .contains("at most one fragment fault directive"),
            "{error}"
        );
        assert!(server.events.is_empty());
    }

    #[test]
    fn completed_query_wins_before_fault_claim() {
        let state = ActiveQueryFaultState::new();

        assert!(state.mark_query_done());
        assert!(
            !state.claim_fault(),
            "a fault worker must not claim permission to kill after query completion"
        );
    }

    struct ActiveQueryServerHandle {
        state: Arc<(Mutex<ActiveQueryState>, Condvar)>,
    }

    #[derive(Default)]
    struct ActiveQueryState {
        events: Vec<&'static str>,
        fragment_started: bool,
        killed: bool,
    }

    impl TestClusterOwner for ActiveQueryServerHandle {
        fn target_host(&self) -> Option<&str> {
            None
        }

        fn target_port(&self) -> Option<u16> {
            None
        }

        fn supports_fault_injection(&self) -> bool {
            true
        }

        fn be_count(&self) -> usize {
            2
        }

        fn be_log_count(&self, index: usize, needle: &str) -> Result<usize> {
            assert_eq!(index, 1);
            assert_eq!(
                needle,
                novarocks_failpoint::observation_marker::TASK_CREATE_APPLIED
            );
            let (lock, _) = self.state.as_ref();
            let mut state = lock.lock().expect("active query state");
            let event = if state.fragment_started {
                "marker:fresh"
            } else {
                "marker:baseline"
            };
            state.events.push(event);
            Ok(usize::from(state.fragment_started))
        }

        fn kill_be(&mut self, index: usize) -> Result<()> {
            assert_eq!(index, 1);
            let (lock, wake) = self.state.as_ref();
            let mut state = lock.lock().expect("active query state");
            state.events.push("kill");
            state.killed = true;
            wake.notify_all();
            Ok(())
        }
    }

    fn kill_be_after_marker_meta() -> QueryMeta {
        QueryMeta {
            kill_be_after_be_log_contains: Some(crate::types::KillBeAfterBeLogDirective {
                be_index: 1,
                pattern: novarocks_failpoint::observation_marker::TASK_CREATE_APPLIED.to_string(),
            }),
            ..QueryMeta::default()
        }
    }

    #[test]
    fn active_query_kill_waits_for_a_fresh_backend_log_marker() {
        let state = Arc::new((Mutex::new(ActiveQueryState::default()), Condvar::new()));
        let cluster_owner: Arc<Mutex<Box<dyn TestClusterOwner>>> =
            Arc::new(Mutex::new(Box::new(ActiveQueryServerHandle {
                state: Arc::clone(&state),
            })));
        let meta = kill_be_after_marker_meta();

        let result =
            execute_with_post_fragment_start_fault(&meta, &cluster_owner, None, None, || {
                let (lock, wake) = state.as_ref();
                let mut query = lock.lock().expect("active query state");
                query.events.push("query:start");
                query.fragment_started = true;
                wake.notify_all();
                query = wake
                    .wait_while(query, |state| !state.killed)
                    .expect("wait for runner kill");
                query.events.push("query:end");
                42
            })
            .expect("active-query fault execution");

        assert_eq!(result, 42);
        let state = state.0.lock().expect("active query state");
        let events = &state.events;
        let query_start = events
            .iter()
            .position(|event| *event == "query:start")
            .expect("the query started");
        assert!(
            events[..query_start]
                .iter()
                .all(|event| *event == "marker:baseline"),
            "polling before the query starts may only observe the baseline: {events:?}"
        );
        assert!(!events[..query_start].is_empty());
        assert_eq!(
            &events[query_start..],
            &["query:start", "marker:fresh", "kill", "query:end"]
        );
    }

    #[test]
    fn query_panic_joins_fault_worker_without_a_late_kill() {
        let state = Arc::new((Mutex::new(ActiveQueryState::default()), Condvar::new()));
        let cluster_owner: Arc<Mutex<Box<dyn TestClusterOwner>>> =
            Arc::new(Mutex::new(Box::new(ActiveQueryServerHandle {
                state: Arc::clone(&state),
            })));
        let meta = kill_be_after_marker_meta();

        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = execute_with_post_fragment_start_fault(
                &meta,
                &cluster_owner,
                None,
                None,
                || -> () {
                    panic!("simulated query panic");
                },
            );
        }));

        assert!(panic.is_err());
        std::thread::sleep(POST_FRAGMENT_START_POLL_INTERVAL * 2);
        let state = state.0.lock().expect("active query state");
        assert!(
            !state.killed,
            "the joined fault worker must not kill a BE after query unwind"
        );
        assert!(
            !state.events.contains(&"kill"),
            "the fault worker must be quiescent before panic resumes"
        );
    }

    /// A fresh BE marker protects the original query's client cancellation.
    const CANCEL_QUERY_MARKER: &str = novarocks_failpoint::observation_marker::TASK_CREATE_APPLIED;

    struct CancelQueryServerHandle {
        state: Arc<(Mutex<CancelQueryState>, Condvar)>,
    }

    #[derive(Default)]
    struct CancelQueryState {
        marker_emitted: bool,
        cancelled: bool,
    }

    impl TestClusterOwner for CancelQueryServerHandle {
        fn target_host(&self) -> Option<&str> {
            None
        }
        fn target_port(&self) -> Option<u16> {
            None
        }
        fn supports_fault_injection(&self) -> bool {
            true
        }
        fn be_count(&self) -> usize {
            3
        }
        fn be_log_count(&self, _index: usize, needle: &str) -> Result<usize> {
            assert_eq!(needle, CANCEL_QUERY_MARKER);
            Ok(usize::from(
                self.state
                    .0
                    .lock()
                    .expect("cancel-query state")
                    .marker_emitted,
            ))
        }
        fn be_log_contents(&self, _index: usize) -> Result<String> {
            Ok(String::new())
        }
    }

    struct CancellationTestServer(Option<thread::JoinHandle<()>>);
    impl CancellationTestServer {
        fn join(self) {
            drop(self);
        }
    }
    impl Drop for CancellationTestServer {
        fn drop(&mut self) {
            if let Some(server) = self.0.take() {
                let result = server.join();
                if !thread::panicking() {
                    result.expect("cancellation HTTP server exits");
                }
            }
        }
    }

    fn cancel_slot_for_test(
        state: Arc<(Mutex<CancelQueryState>, Condvar)>,
    ) -> (QueryCancelSlot, CancellationTestServer) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        listener.set_nonblocking(true).unwrap();
        let server = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(5);
            for method in ["POST", "DELETE"] {
                let mut stream = loop {
                    match listener.accept() {
                        Ok((stream, _)) => break stream,
                        Err(error)
                            if error.kind() == std::io::ErrorKind::WouldBlock
                                && Instant::now() < deadline =>
                        {
                            sleep(Duration::from_millis(1))
                        }
                        Err(error) => panic!("accept test cancellation request: {error}"),
                    }
                };
                // The listener is nonblocking only to bound accept; read complete requests
                // with the existing stream timeouts on every supported host.
                stream.set_nonblocking(false).unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                stream
                    .set_write_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                let mut header = Vec::new();
                while !header.ends_with(b"\r\n\r\n") {
                    let mut byte = [0];
                    stream.read_exact(&mut byte).unwrap();
                    header.push(byte[0]);
                }
                let header = String::from_utf8(header).unwrap();
                let path = if method == "POST" {
                    "/v1/statement"
                } else {
                    "/query/selected"
                };
                assert!(header.starts_with(&format!("{method} {path} HTTP/1.1\r\n")));
                let length = header
                    .lines()
                    .find_map(|line| {
                        let (key, value) = line.split_once(':')?;
                        key.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().unwrap())
                    })
                    .unwrap_or(0);
                let mut body = vec![0; length];
                stream.read_exact(&mut body).unwrap();
                if method == "POST" {
                    let body = format!(
                        r#"{{"id":"20261029_120000_00001_abcde","nextUri":"http://127.0.0.1:{port}/query/selected"}}"#
                    );
                    write!(stream,"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",body.len(),body).unwrap();
                } else {
                    stream.write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                    let (lock, wake) = state.as_ref();
                    lock.lock().unwrap().cancelled = true;
                    wake.notify_all();
                }
            }
        });
        let server = CancellationTestServer(Some(server));
        let client = novarocks_test_trino_client::TrinoClient::new(
            novarocks_test_trino_client::ClientConfig {
                host: "127.0.0.1".into(),
                port,
                user: "root".into(),
                source: "fault-cancellation-test".into(),
            },
        )
        .unwrap();
        let pending = client
            .submit(
                &novarocks_test_trino_client::ClientSession::new("Asia/Shanghai"),
                "SELECT 1",
                Instant::now() + Duration::from_secs(3),
            )
            .unwrap();
        let slot = QueryCancelSlot::default();
        slot.install(pending.cancel_handle()).unwrap();
        (slot, server)
    }

    fn cancel_query_after_marker_meta() -> QueryMeta {
        QueryMeta {
            cancel_query_after_be_log_contains: Some(CANCEL_QUERY_MARKER.to_string()),
            ..QueryMeta::default()
        }
    }

    #[test]
    fn client_cancel_waits_for_a_fresh_marker_and_deletes_its_own_next_uri() {
        let state = Arc::new((Mutex::new(CancelQueryState::default()), Condvar::new()));
        let cluster_owner: Arc<Mutex<Box<dyn TestClusterOwner>>> =
            Arc::new(Mutex::new(Box::new(CancelQueryServerHandle {
                state: Arc::clone(&state),
            })));
        let (slot, http_server) = cancel_slot_for_test(state.clone());
        let result = execute_with_post_fragment_start_fault(
            &cancel_query_after_marker_meta(),
            &cluster_owner,
            Some(slot),
            None,
            || {
                let (lock, wake) = state.as_ref();
                let mut query = lock.lock().unwrap();
                assert!(!query.cancelled);
                query.marker_emitted = true;
                wake.notify_all();
                let (query, timeout) = wake
                    .wait_timeout_while(query, Duration::from_secs(3), |query| !query.cancelled)
                    .unwrap();
                assert!(
                    !timeout.timed_out(),
                    "client DELETE must release the original query"
                );
                query.cancelled
            },
        );
        http_server.join();
        assert!(result.unwrap());
    }

    #[test]
    fn expired_shared_deadline_never_claims_a_post_query_fault() {
        let state = Arc::new((Mutex::new(CancelQueryState::default()), Condvar::new()));
        let cluster_owner: Arc<Mutex<Box<dyn TestClusterOwner>>> =
            Arc::new(Mutex::new(Box::new(CancelQueryServerHandle {
                state: Arc::clone(&state),
            })));
        let error = execute_with_post_fragment_start_fault(
            &cancel_query_after_marker_meta(),
            &cluster_owner,
            Some(QueryCancelSlot::default()),
            Some(Instant::now()),
            || (),
        )
        .expect_err("expired deadline must fail before claiming the fault");
        assert!(error.to_string().contains("timed out"));
        assert!(!state.0.lock().unwrap().cancelled);
    }

    #[test]
    fn deadline_cancel_waits_for_the_installed_statement_handle() {
        let state = Arc::new((Mutex::new(CancelQueryState::default()), Condvar::new()));
        let server: Arc<Mutex<Box<dyn TestClusterOwner>>> =
            Arc::new(Mutex::new(Box::new(CancelQueryServerHandle {
                state: Arc::clone(&state),
            })));
        let slot = QueryCancelSlot::default();
        let fault_state = ActiveQueryFaultState::new();
        let mut sent = false;
        maybe_cancel_query_near_deadline(
            &server,
            &fault_state,
            Some(&slot),
            Instant::now() + Duration::from_millis(50),
            &mut sent,
        )
        .unwrap();
        assert!(!sent, "pending POST has no cancellation capability yet");
        let (installed, http_server) = cancel_slot_for_test(state.clone());
        let handle = installed.0.lock().unwrap().clone().unwrap();
        slot.install(handle).unwrap();
        maybe_cancel_query_near_deadline(
            &server,
            &fault_state,
            Some(&slot),
            Instant::now() + Duration::from_millis(90),
            &mut sent,
        )
        .unwrap();
        http_server.join();
        assert!(sent);
        assert!(state.0.lock().unwrap().cancelled);
        assert!(!fault_state.query_is_done());
        slot.clear().unwrap();
        sent = false;
        maybe_cancel_query_near_deadline(
            &server,
            &fault_state,
            Some(&slot),
            Instant::now() + Duration::from_millis(50),
            &mut sent,
        )
        .unwrap();
        assert!(
            !sent,
            "completed statement clears its cancellation capability"
        );
    }

    fn restart_process_id(seed: &str) -> novarocks_cluster_types::WorkerProcessId {
        seed.parse().expect("fixture UUIDv7 backend process id")
    }

    struct DurableRestartServer {
        log: PathBuf,
        first_empty_read: Mutex<Option<std::sync::mpsc::Sender<()>>>,
        original_deadline: Instant,
        restarts: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl TestClusterOwner for DurableRestartServer {
        fn target_host(&self) -> Option<&str> {
            None
        }
        fn target_port(&self) -> Option<u16> {
            None
        }
        fn be_current_live_log_line(
            &self,
            _index: usize,
            matches: &dyn Fn(&str) -> bool,
        ) -> Result<Option<String>> {
            let log = std::fs::read_to_string(&self.log)?;
            let line = log.lines().find(|line| matches(line)).map(str::to_owned);
            if line.is_none()
                && let Some(signal) = self.first_empty_read.lock().unwrap().take()
            {
                signal.send(()).unwrap();
            }
            Ok(line)
        }
        fn restart_be_until(&mut self, _index: usize, deadline: Instant) -> Result<()> {
            assert_eq!(deadline, self.original_deadline);
            self.restarts.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        fn worker_process_id(
            &self,
            _index: usize,
        ) -> Result<novarocks_cluster_types::WorkerProcessId> {
            Ok(restart_process_id("018f3d8a-2b4c-7d6f-8f90-123456789abc"))
        }
        fn be_current_log_contents(&self, _index: usize) -> Result<String> {
            Ok(String::new())
        }
    }

    fn durable_restart_server(
        log: PathBuf,
        original_deadline: Instant,
        first_empty_read: Option<std::sync::mpsc::Sender<()>>,
    ) -> (
        Arc<Mutex<Box<dyn TestClusterOwner>>>,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let restarts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let server = DurableRestartServer {
            log,
            first_empty_read: Mutex::new(first_empty_read),
            original_deadline,
            restarts: Arc::clone(&restarts),
        };
        (Arc::new(Mutex::new(Box::new(server))), restarts)
    }

    #[test]
    fn restart_socket_arrival_waits_for_delayed_durable_marker_before_replacement() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("be.log");
        std::fs::write(&log, "").unwrap();
        let token = format!(
            "durable-{}",
            novarocks_cluster_types::testkit::worker_process_id()
        );
        let rendezvous = RestartAfterEstablishRendezvous::bind(&token).unwrap();
        let path = rendezvous.path.clone();
        let original = restart_process_id("018f3d8a-2b4c-7d6e-8f90-123456789abc");
        let marker = format!(
            "{PARTICIPATION_ESTABLISH_OBSERVED} execution_id=10:20:1 backend_index=1 process_id={original} token={token}\n"
        );
        let deadline = Instant::now() + Duration::from_secs(2);
        let (first_read, empty_read) = std::sync::mpsc::channel();
        let (server, restarts) = durable_restart_server(log.clone(), deadline, Some(first_read));
        let notifying_token = token.clone();
        let writer = thread::spawn(move || {
            let mut socket = UnixStream::connect(path).unwrap();
            socket.write_all(notifying_token.as_bytes()).unwrap();
            socket.shutdown(Shutdown::Write).unwrap();
            // Publication follows the runner's first empty durable read, so
            // the socket notification cannot accidentally imply log visibility.
            empty_read.recv_timeout(Duration::from_secs(2)).unwrap();
            std::fs::write(log, marker).unwrap();
            let mut released = Vec::new();
            socket.read_to_end(&mut released).unwrap();
        });
        let held = rendezvous.wait_for_trigger(deadline).unwrap().unwrap();
        let observed = wait_for_restart_marker(
            &server,
            1,
            &token,
            PARTICIPATION_ESTABLISH_OBSERVED,
            deadline,
            || {
                assert!(
                    server.try_lock().is_ok(),
                    "cancellation must not hold the role owner"
                );
                assert_eq!(restarts.load(Ordering::SeqCst), 0);
                Ok(false)
            },
        )
        .unwrap();
        let execution = restart_backend_and_prove_no_restore(
            &mut **server.lock().unwrap(),
            1,
            &token,
            original,
            PARTICIPATION_ESTABLISH_OBSERVED,
            &observed,
            TASK_RESTART_CONTRACT,
            deadline,
        )
        .unwrap();
        assert_eq!(execution, "10:20:1");
        assert_eq!(restarts.load(Ordering::SeqCst), 1);
        drop(held);
        writer.join().unwrap();
    }

    #[test]
    fn restart_marker_wait_keeps_original_deadline_and_cancellation() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("be.log");
        std::fs::write(&log, "").unwrap();
        let deadline = Instant::now() + Duration::from_millis(20);
        let (server, restarts) = durable_restart_server(log, deadline, None);
        let error = wait_for_restart_marker(
            &server,
            1,
            "selected",
            PARTICIPATION_ESTABLISH_OBSERVED,
            deadline,
            || Ok(false),
        )
        .unwrap_err();
        assert!(error.to_string().contains("original deadline expired"));
        assert_eq!(restarts.load(Ordering::SeqCst), 0);
        let error = wait_for_restart_marker(
            &server,
            1,
            "selected",
            PARTICIPATION_ESTABLISH_OBSERVED,
            Instant::now() + Duration::from_secs(2),
            || {
                assert!(server.try_lock().is_ok());
                Ok(true)
            },
        )
        .unwrap_err();
        assert!(error.to_string().contains("query completed"));
        assert_eq!(restarts.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn restart_marker_wait_does_not_ignore_foreign_or_malformed_process_identity() {
        let original = restart_process_id("018f3d8a-2b4c-7d6e-8f90-123456789abc");
        for (process, expected) in [
            ("invalid", "invalid process_id"),
            (
                "018f3d8a-2b4c-7d6f-8f90-123456789abc",
                "process identity differs",
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let log = dir.path().join("be.log");
            // Ignore a sibling token, but reject the first exact-token line
            // even when a later exact-token line has a more favorable identity.
            std::fs::write(&log, format!(
                "{PARTICIPATION_ESTABLISH_OBSERVED} execution_id=10:20:1 process_id={original} token=selected-other\n\
                 {PARTICIPATION_ESTABLISH_OBSERVED} execution_id=10:20:1 process_id={process} token=selected\n\
                 {PARTICIPATION_ESTABLISH_OBSERVED} execution_id=10:20:1 process_id={original} token=selected\n"
            )).unwrap();
            let deadline = Instant::now() + Duration::from_secs(2);
            let (server, restarts) = durable_restart_server(log, deadline, None);
            let observed = wait_for_restart_marker(
                &server,
                1,
                "selected",
                PARTICIPATION_ESTABLISH_OBSERVED,
                deadline,
                || Ok(false),
            )
            .unwrap();
            let error = restart_backend_and_prove_no_restore(
                &mut **server.lock().unwrap(),
                1,
                "selected",
                original,
                PARTICIPATION_ESTABLISH_OBSERVED,
                &observed,
                TASK_RESTART_CONTRACT,
                deadline,
            )
            .unwrap_err();
            assert!(format!("{error:#}").contains(expected), "{error:#}");
            assert_eq!(restarts.load(Ordering::SeqCst), 0);
        }
    }

    #[test]
    fn restart_nonrestore_proof_accepts_a_distinct_process_without_old_execution() {
        let old = restart_process_id("018f3d8a-2b4c-7d6e-8f90-123456789abc");
        let new = restart_process_id("018f3d8a-2b4c-7d6f-8f90-123456789abc");
        validate_restarted_process_has_no_attempt_evidence(
            "",
            "10:20:1",
            old,
            new,
            TASK_RESTART_CONTRACT,
        )
        .expect("a distinct fresh process with no old execution is valid");
    }

    #[test]
    fn restart_nonrestore_proof_rejects_same_process_identity() {
        let process_id = restart_process_id("018f3d8a-2b4c-7d6e-8f90-123456789abc");
        let error = validate_restarted_process_has_no_attempt_evidence(
            "",
            "10:20:1",
            process_id,
            process_id,
            TASK_RESTART_CONTRACT,
        )
        .expect_err("restart must install a new WorkerProcessId");
        assert!(error.to_string().contains("retained process identity"));
    }

    /// The task protocol names its own two admission points, and its markers
    /// attribute a backend process in `backend=` rather than `process_id=`.
    /// Reading the retired field name here would make every task-protocol
    /// restart proof pass for the wrong reason.
    #[test]
    fn task_restart_nonrestore_proof_rejects_old_execution_admission_state() {
        let old = restart_process_id("018f3d8a-2b4c-7d6e-8f90-123456789abc");
        let new = restart_process_id("018f3d8a-2b4c-7d6f-8f90-123456789abc");
        for marker in [
            novarocks_failpoint::observation_marker::PARTICIPATION_ESTABLISH_APPLIED,
            novarocks_failpoint::observation_marker::TASK_CREATE_APPLIED,
        ] {
            let log = format!("{marker} execution_id=10:20:1 coordinator=fe backend={new}\n");
            let error = validate_restarted_process_has_no_attempt_evidence(
                &log,
                "10:20:1",
                old,
                new,
                TASK_RESTART_CONTRACT,
            )
            .expect_err("old execution admission state must fail");
            assert!(error.to_string().contains(marker));
        }
    }

    #[test]
    fn task_restart_nonrestore_proof_rejects_retired_process_identity() {
        let old = restart_process_id("018f3d8a-2b4c-7d6e-8f90-123456789abc");
        let new = restart_process_id("018f3d8a-2b4c-7d6f-8f90-123456789abc");
        let log = format!(
            "{marker} execution_id=other stage=1 task=2 backend={old}\n",
            marker = novarocks_failpoint::observation_marker::TASK_CREATE_APPLIED
        );
        let error = validate_restarted_process_has_no_attempt_evidence(
            &log,
            "10:20:1",
            old,
            new,
            TASK_RESTART_CONTRACT,
        )
        .expect_err("new process must not emit retired identity");
        assert!(error.to_string().contains("retired process_id"));
    }

    #[test]
    fn task_restart_directive_arms_the_generic_lifecycle_hook() {
        let mut server = RecordingServerHandle::default();
        let meta = QueryMeta {
            restart_be_after_establish_participation_index: Some(1),
            ..QueryMeta::default()
        };

        apply_pre_query(&meta, &mut server).expect("arm establish-participation restart");

        assert_eq!(
            server.events,
            vec!["arm-rfo-8r2:restart-after-establish-participation:1"]
        );
    }

    #[test]
    fn task_restart_directive_validates_its_backend_index() {
        let mut server = RecordingServerHandle::default();
        let meta = QueryMeta {
            restart_be_after_establish_participation_index: Some(3),
            ..QueryMeta::default()
        };

        let error = apply_pre_query(&meta, &mut server)
            .expect_err("an out-of-range backend index must fail before arming");

        assert!(
            error.to_string().contains(
                "restart_be_after_establish_participation_index 3 is out of bounds for 3 BE(s)"
            ),
            "unexpected error: {error}"
        );
        assert!(server.events.is_empty());
    }

    #[test]
    fn fe_kill_after_be_log_and_task_restart_are_mutually_exclusive() {
        let mut server = RecordingServerHandle::default();
        let meta = QueryMeta {
            restart_be_after_establish_participation_index: Some(1),
            kill_fe_after_be_log_contains: Some(
                novarocks_failpoint::observation_marker::TASK_CREATE_APPLIED.to_string(),
            ),
            ..QueryMeta::default()
        };

        let error = apply_pre_query(&meta, &mut server)
            .expect_err("one step may arm only one lifecycle failure");

        assert!(
            error
                .to_string()
                .contains("at most one query lifecycle fault directive"),
            "unexpected error: {error}"
        );
        assert!(server.events.is_empty());
    }
}
