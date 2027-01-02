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

//! Finite RPC fault grants owned by one actual role launch.

use novarocks_cluster_types::WorkerProcessId;
use novarocks_dev_controls::scope::{
    ActionClaim, ControlCancellation, GrantHandle, ProcessBinding,
};
use novarocks_dev_controls::target_binding::{ReplayExit, TaskObservationFact};
#[cfg(test)]
use novarocks_dev_controls::target_binding::{
    RoleProcessReceipt, StatementInputNomination, StatementWorkNomination,
};
use novarocks_dev_controls::target_binding::{StatementExecutionBinding, StatementTaskBinding};
use novarocks_dev_controls::{QueryLifecycleFaultKind, QueryLifecycleFaultScope};
use novarocks_execution_types::QueryExecutionId;
use novarocks_execution_types::task_execution::identity::{NodeExecutionRef, TaskIdentity};
#[cfg(test)]
use novarocks_execution_types::{AttemptId, QueryId};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use novarocks_dev_controls::rpc_binding::{
    FaultGrant, HoldGrant, RpcBindings, fault_binding_path, grant_retired,
};
#[derive(Debug)]
struct Claimed {
    failure: Arc<OnceLock<String>>,
    replay_barrier: bool,
    scope: QueryLifecycleFaultScope,
    kind: QueryLifecycleFaultKind,
    grant_id: String,
    binding: StatementExecutionBinding,
    selected_task: Option<(u32, u32)>,
    memory_hold: Option<novarocks_dev_controls::memory::TaskHold>,
    ended: Arc<AtomicBool>,
    root: PathBuf,
    permission: Mutex<ActionClaim>,
    hit: Mutex<Option<Result<(), String>>>,
    dropped_stream: std::sync::OnceLock<(NodeExecutionRef, u64)>,
}
#[derive(Clone, Debug)]
pub struct RpcFaultClaim {
    inner: Arc<Claimed>,
}
impl std::ops::Deref for RpcFaultClaim {
    type Target = QueryLifecycleFaultScope;
    fn deref(&self) -> &Self::Target {
        &self.inner.scope
    }
}
impl RpcFaultClaim {
    pub fn record_stream_drop(&self, node_execution: NodeExecutionRef, generation: u64) {
        // The one-shot claim belongs to this exact stream, including its generation.
        let _ = self.inner.dropped_stream.set((node_execution, generation));
    }

    pub fn requires_replay_barrier(&self) -> bool {
        self.inner.replay_barrier
    }
    pub fn action_ended(&self) -> Result<bool, String> {
        let cancellation = self.cancellation();
        if grant_retired(
            &self.inner.root,
            self.inner.kind,
            self.inner.binding.backend_index,
            &self.inner.binding.statement_run_token,
            &self.inner.binding.target_session_id,
            cancellation.launch_id(),
            self.inner.scope.process_id,
            &self.inner.ended,
        )? {
            return Ok(true);
        }
        action_ended(
            &self.inner.root,
            self.inner.kind,
            &self.inner.binding,
            &self.inner.ended,
        )
    }
    pub fn root(&self) -> &Path {
        &self.inner.root
    }
    pub fn cancellation(&self) -> ControlCancellation {
        self.inner
            .permission
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .cancellation()
    }
    pub fn record_split_hold(&self, identity: TaskIdentity, node: i32) -> Result<(), String> {
        if self.inner.kind != QueryLifecycleFaultKind::SplitConsumptionHold
            || self.inner.selected_task
                != Some((identity.stage_id().get(), identity.task_id().get()))
            || self.execution_id != identity.query_execution_id()
            || self.process_id != identity.worker_process_id()
        {
            return Err("scan queue differs from selected statement or Task".into());
        }
        let target = novarocks_dev_controls::target_binding::StatementSplitBinding {
            statement: self.inner.binding.clone(),
            stage_id: identity.stage_id().get(),
            task_id: identity.task_id().get(),
            plan_node_id: node,
        };
        let path = fault_binding_path(
            &self.inner.root,
            self.inner.kind,
            self.backend_index,
            &self.token,
        );
        target
            .write_private(&path.with_extension("scan.json"))
            .map_err(|e| e.to_string())?;
        self.record_hit()
    }

    /// The selected action and its role scope are distinct release authors.
    /// Keep the original claim in this caller-owned future; no background
    /// task, new permission or file interpretation escapes the RPC owner.
    pub async fn wait_for_action_end(self) -> Result<(), String> {
        let cancellation = self.cancellation();
        loop {
            if !cancellation.is_active() || self.action_ended()? {
                return Ok(());
            }
            // Reuse the finite RPC action observation cadence. This is
            // control-file polling, not a delay applied to connector work.
            tokio::select! {
                _ = cancellation.cancelled() => return Ok(()),
                _ = tokio::time::sleep(std::time::Duration::from_millis(20)) => {},
            }
        }
    }
    pub(crate) fn retain_failure(&self, error: &str) {
        self.inner.failure.get_or_init(|| {
            format!(
                "BE[{}] {} for {:?} on {}: {error}",
                self.backend_index,
                self.inner.kind.as_str(),
                self.execution_id,
                self.process_id
            )
        });
    }

    pub fn record_hit(&self) -> Result<(), String> {
        self.record_hit_once(|path| std::fs::remove_file(path))
    }

    fn record_hit_once(
        &self,
        cleanup: impl FnOnce(&Path) -> std::io::Result<()>,
    ) -> Result<(), String> {
        let mut state = self.inner.hit.lock().map_err(|_| {
            self.retain_failure("Action hit state lock failed");
            "Action hit state lock failed"
        })?;
        if let Some(result) = state.as_ref() {
            return result.clone();
        }
        let result = match self.action_ended() {
            Ok(true) => Err("Action grant ended before a new hit".into()),
            Ok(false) => self.publish_hit(cleanup),
            Err(error) => Err(error),
        };
        let result = result.inspect_err(|error| self.retain_failure(error));
        *state = Some(result.clone());
        result
    }
    fn publish_hit(
        &self,
        cleanup: impl FnOnce(&Path) -> std::io::Result<()>,
    ) -> Result<(), String> {
        let mut permission = self
            .inner
            .permission
            .lock()
            .map_err(|_| "Fault claim lock failed")?;
        permission.record_hit().map_err(|error| error.to_string())?;
        // This is output from the existing action point, never authorization
        // for a later attempt. The receiver records it only after Accepted.
        let cancellation = permission.cancellation();
        drop(permission);
        self.publish_receipt(cancellation.launch_id(), None, cleanup)
    }

    /// The rendezvous determines its exit under its own lock. Report outside
    /// that lock, after releasing any work blocked by this action.
    pub fn record_replay_exit(&self, reason: ReplayExit) -> Result<(), String> {
        self.publish_receipt(self.cancellation().launch_id(), Some(reason), |path| {
            std::fs::remove_file(path)
        })
        .inspect_err(|error| self.retain_failure(error))
    }

    fn publish_receipt(
        &self,
        launch: &str,
        exit: Option<ReplayExit>,
        cleanup: impl FnOnce(&Path) -> std::io::Result<()>,
    ) -> Result<(), String> {
        let event = if exit.is_some() { "exit" } else { "hit" };
        let mut record = serde_json::json!({
            "schema_version": 1,
            "event": event,
            "domain": "native",
            "action": self.inner.kind.as_str(),
            "grant_id": self.inner.grant_id,
            "launch_id": launch,
            "binding": self.inner.binding,
        });
        if let Some(exit) = exit {
            record["reason"] = serde_json::json!(exit);
        }
        let bytes = serde_json::to_vec(&record).map_err(|error| error.to_string())?;
        if bytes.len() > 4096 {
            return Err(format!("Action {event} receipt exceeds byte bound"));
        }
        let path = fault_binding_path(
            &self.inner.root,
            self.inner.kind,
            self.backend_index,
            &self.token,
        )
        .with_extension(format!("{event}.json"));
        let mut options = std::fs::OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        // The runner can poll while the action executes. Publish a complete
        // immutable record atomically; a partial JSON file is never a hit.
        let staging = path.with_extension("pending");
        let mut file = options
            .open(&staging)
            .map_err(|error| format!("publish Action {event}: {error}"))?;
        std::io::Write::write_all(&mut file, &bytes)
            .and_then(|()| file.sync_all())
            .map_err(|error| format!("retain Action {event}: {error}"))?;
        std::fs::hard_link(&staging, &path)
            .map_err(|error| format!("publish completed Action {event}: {error}"))?;
        cleanup(&staging).map_err(|error| format!("remove Action {event} staging file: {error}"))
    }
}

#[derive(Debug)]
pub struct RpcHoldClaim {
    pub token: String,
    pub backend_index: usize,
    pub process_id: WorkerProcessId,
    permission: ActionClaim,
}
impl RpcHoldClaim {
    pub fn cancellation(&self) -> ControlCancellation {
        self.permission.cancellation()
    }
    pub fn record_hit(&mut self) -> Result<(), String> {
        self.permission
            .record_hit()
            .map_err(|error| error.to_string())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ReplayRequest {
    task: TaskIdentity,
    operation: novarocks_execution_types::TaskOperationId,
    node: novarocks_execution_types::PlanNodeId,
    offer: novarocks_execution_types::SplitOffer,
    fingerprint: novarocks_execution_types::ContentFingerprint,
}
#[derive(Debug)]
struct PendingReplay {
    original: ReplayRequest,
    // Closing this sender releases the original terminal event, including
    // on rollback or a reconnect while the first response is in flight.
    hold: tokio::sync::watch::Sender<Option<RpcFaultClaim>>,
}

pub struct RpcReplayTargetReservation {
    controls: Arc<RpcTestControls>,
    original: ReplayRequest,
    claim: Option<RpcFaultClaim>,
    dropped: bool,
}
impl RpcReplayTargetReservation {
    pub fn activate(&mut self, claim: RpcFaultClaim) -> Result<(), String> {
        self.claim = Some(claim);
        Ok(())
    }
    pub fn acknowledgement_dropped(&mut self) {
        let mut pending = self
            .controls
            .replay_reservations
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let target = pending
            .get_mut(&self.original.task.query_execution_id())
            .expect("selected terminal delivery");
        target.hold.send_replace(self.claim.take());
        self.dropped = true;
    }
}
impl Drop for RpcReplayTargetReservation {
    fn drop(&mut self) {
        if !self.dropped {
            self.controls
                .replay_reservations
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&self.original.task.query_execution_id());
        }
    }
}

/// Composition constructs this once and injects the same role-local handle
/// into only the RPC domain owners. There is no process-global accessor.
#[derive(Debug)]
pub struct RpcTestControls {
    pub(crate) root_backings: OnceLock<crate::memory_test_control::RootBackings>,
    observation: OnceLock<Arc<crate::test_observation_controls::WorkerObservationControls>>,
    failure: Arc<OnceLock<String>>,
    faults: Vec<FaultGrant>,
    holds: Vec<HoldGrant>,
    held_once: Mutex<HashSet<usize>>,
    claimed: Mutex<HashMap<(QueryLifecycleFaultKind, QueryExecutionId), RpcFaultClaim>>,
    replay_reservations: Mutex<HashMap<QueryExecutionId, PendingReplay>>,
    restart: Mutex<
        HashMap<
            novarocks_execution_types::task_execution::identity::NodeExecutionRef,
            RpcFaultClaim,
        >,
    >,
}
impl RpcTestControls {
    pub fn from_grants(handles: Vec<GrantHandle>) -> Result<Self, String> {
        let (faults, holds) = RpcBindings::from_grants(handles)?.into_grants();
        Ok(Self {
            failure: Arc::default(),
            root_backings: OnceLock::new(),
            observation: OnceLock::new(),
            faults,
            holds,
            held_once: Mutex::new(HashSet::new()),
            claimed: Mutex::new(HashMap::new()),
            replay_reservations: Mutex::new(HashMap::new()),
            restart: Mutex::new(HashMap::new()),
        })
    }
    /// Matches the declared gate without claiming an ACK-drop before acceptance.
    pub fn reserve_task_update_replay_target(
        self: &Arc<Self>,
        request: &novarocks_execution_types::UpdateTask,
    ) -> Result<Option<RpcReplayTargetReservation>, String> {
        let identity = request.identity();
        let execution = identity.query_execution_id();
        let process = identity.worker_process_id();
        let kind = QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop;
        let novarocks_execution_types::TaskDomainUpdate::SplitAssignment(intent) = request.domain()
        else {
            return Ok(None);
        };
        if !intent.no_more_splits() || intent.offer().range().is_none() {
            return Ok(None);
        }
        let original = ReplayRequest {
            task: identity,
            operation: request.envelope().operation_id(),
            node: intent.node(),
            offer: intent.offer(),
            fingerprint: intent.payload().fingerprint(),
        };
        let claimed = self.claimed.lock().map_err(|_| "Fault claim lock failed")?;
        if claimed.contains_key(&(kind, execution)) {
            drop(claimed);
            let matched = {
                let mut pending = self
                    .replay_reservations
                    .lock()
                    .map_err(|_| "Replay reservation lock failed")?;
                if !pending
                    .get(&execution)
                    .is_some_and(|row| row.original == original && row.hold.borrow().is_some())
                {
                    return Ok(None);
                }
                pending.remove(&execution).unwrap()
            };
            let claim = matched
                .hold
                .borrow()
                .clone()
                .expect("selected ACK was dropped");
            if !claim.cancellation().is_active() || claim.action_ended()? {
                return Err("Replay arrived after the selected fault window".into());
            }
            claim.record_replay_exit(ReplayExit::Matched)?;
            return Ok(None);
        }
        for grant in self
            .faults
            .iter()
            .filter(|grant| grant.kind == kind && grant.replay_barrier && !grant.bind)
        {
            if !grant.handle.cancellation().is_active()
                || grant.handle.cancellation().process() != ProcessBinding::Worker(process)
                || grant_retired(
                    &grant.root,
                    kind,
                    grant.backend_index,
                    &grant.statement_run_token,
                    &grant.target_session_id,
                    grant.handle.cancellation().launch_id(),
                    process,
                    &grant.ended,
                )?
            {
                continue;
            }
            let binding = match StatementExecutionBinding::read_private(&fault_binding_path(
                &grant.root,
                kind,
                grant.backend_index,
                &grant.statement_run_token,
            )) {
                Ok(binding) => binding,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(format!("read nominated replay gate: {error}")),
            };
            if binding.target_session_id != grant.target_session_id
                || binding.statement_run_token != grant.statement_run_token
                || binding.backend_index != grant.backend_index
                || binding.execution().map_err(|error| error.to_string())? != execution
                || binding.process().map_err(|error| error.to_string())? != process
                || action_ended(&grant.root, kind, &binding, &grant.ended)?
            {
                continue;
            }
            let mut pending = self
                .replay_reservations
                .lock()
                .map_err(|_| "Replay reservation lock failed")?;
            if pending.contains_key(&execution) {
                return Ok(None);
            }
            pending.insert(
                execution,
                PendingReplay {
                    original,
                    hold: tokio::sync::watch::channel(None).0,
                },
            );
            return Ok(Some(RpcReplayTargetReservation {
                controls: Arc::clone(self),
                original,
                claim: None,
                dropped: false,
            }));
        }
        Ok(None)
    }

    /// Delay only the selected terminal status on the RPC stream. Dropping
    /// the receiver (e.g. on disconnect) leaves the same selection intact.
    pub fn terminal_status_hold(
        &self,
        task: TaskIdentity,
    ) -> Option<impl std::future::Future<Output = Result<(), String>> + Send + use<>> {
        let mut rx = self
            .replay_reservations
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&task.query_execution_id())
            .filter(|row| row.original.task == task)?
            .hold
            .subscribe();
        Some(async move {
            let claim = loop {
                if let Some(claim) = rx.borrow_and_update().clone() {
                    break claim;
                }
                if rx.changed().await.is_err() {
                    return Ok(());
                }
            };
            tokio::select! {
                _=rx.changed()=>Ok(()),
                end=claim.wait_for_action_end()=>end,
            }
        })
    }

    pub fn claimed_task_update_replay(
        &self,
        identity: TaskIdentity,
    ) -> Result<RpcFaultClaim, String> {
        self.claimed
            .lock()
            .map_err(|_| "Fault claim lock failed")?
            .get(&(
                QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop,
                identity.query_execution_id(),
            ))
            .filter(|claim| claim.process_id == identity.worker_process_id())
            .cloned()
            .ok_or_else(|| "replay gate cannot activate before the actual ACK-drop claim".into())
    }

    pub fn claim(
        &self,
        kind: QueryLifecycleFaultKind,
        execution: QueryExecutionId,
        process: WorkerProcessId,
        persistent: bool,
    ) -> Result<Option<RpcFaultClaim>, String> {
        self.claim_inner(kind, execution, process, persistent, false, None)
    }

    /// Reserve the real once grant before the second Root read can offer Data.
    /// This permits only a finite hold, never an execution failure or a hit.
    /// Activation must still be probed before the original Task submission.
    pub fn claim_dormant_after_visible_prefix(
        &self,
        execution: QueryExecutionId,
        process: WorkerProcessId,
    ) -> Result<Option<RpcFaultClaim>, String> {
        self.claim_inner(
            QueryLifecycleFaultKind::TaskExecutionFailureAfterVisiblePrefix,
            execution,
            process,
            true,
            true,
            None,
        )
    }

    /// Only this owner's original reservation can observe its exact enable.
    /// A missing, ended or cancelled activation is not permission to fail.
    pub fn after_visible_prefix_enabled(&self, claim: &RpcFaultClaim) -> Result<bool, String> {
        if claim.inner.kind != QueryLifecycleFaultKind::TaskExecutionFailureAfterVisiblePrefix {
            return Err("visible-prefix activation requires its own Action".into());
        }
        let same_owner = self
            .claimed
            .lock()
            .map_err(|_| "Fault claim lock failed")?
            .get(&(claim.inner.kind, claim.execution_id))
            .is_some_and(|owned| Arc::ptr_eq(&owned.inner, &claim.inner));
        if !same_owner {
            return Err("visible-prefix activation requires the original claim owner".into());
        }
        if !claim.cancellation().is_active() || claim.action_ended()? {
            return Ok(false);
        }
        visible_prefix_activation(&claim.inner.root, &claim.inner.binding)
    }

    pub fn claim_task(
        &self,
        kind: QueryLifecycleFaultKind,
        identity: TaskIdentity,
        persistent: bool,
    ) -> Result<Option<RpcFaultClaim>, String> {
        self.claim_inner(
            kind,
            identity.query_execution_id(),
            identity.worker_process_id(),
            persistent,
            false,
            Some(identity),
        )
    }

    pub fn install_observation(
        &self,
        observation: Arc<crate::test_observation_controls::WorkerObservationControls>,
    ) {
        self.observation
            .set(observation)
            .expect("one observation domain per BE test session");
    }

    /// Record catch-up only for a successor of the stream this role dropped.
    /// Reading an existing claim can never arm or consume a fault.
    pub fn observe_stream_recovery(&self, node_execution: NodeExecutionRef, generation: u64) {
        let execution = node_execution.query_execution_id();
        let Some(scope) = self.claimed.lock().ok().and_then(|claims| {
            claims
                .get(&(
                    QueryLifecycleFaultKind::TaskStatusSubscriptionDrop,
                    execution,
                ))
                .cloned()
        }) else {
            return;
        };
        let Some(&(original, dropped)) = scope.inner.dropped_stream.get() else {
            return;
        };
        if original != node_execution || generation <= dropped {
            return;
        }
        match Self::active_hit(Some(scope.clone())) {
            Err(error) => scope.retain_failure(&error),
            Ok(None) => {}
            Ok(Some(scope)) => {
                if let Some(controls) = self.observation.get()
                    && controls.owns_backend(node_execution.worker_process_id())
                    && let Some(observer) = controls.task_observer(execution)
                    && observer.observes_statement(&scope.inner.binding)
                {
                    observer.observe_task(
                        None,
                        TaskObservationFact::StreamRecovered {
                            coordinator: node_execution.coordinator_process_id().to_string(),
                            dropped_generation: dropped,
                            generation,
                        },
                    );
                }
                eprintln!(
                    "{} execution_id={}:{}:{} backend_index={} token={} dropped_generation={dropped} generation={generation}",
                    novarocks_observation_markers::TASK_STATUS_SUBSCRIPTION_RECOVERED,
                    execution.query_id().high(),
                    execution.query_id().low(),
                    execution.attempt_id().get(),
                    scope.backend_index,
                    scope.token,
                );
            }
        }
    }

    /// Never acquire a grant as a side effect of observing a subscription.
    pub(crate) fn has_claimed_split_hold(&self, execution: QueryExecutionId) -> bool {
        self.claimed.lock().is_ok_and(|claims| {
            claims.contains_key(&(QueryLifecycleFaultKind::SplitConsumptionHold, execution))
        })
    }

    pub fn has_counter_gate(&self) -> bool {
        self.faults
            .iter()
            .any(|g| g.kind == QueryLifecycleFaultKind::TaskFinalCountersHold)
    }

    /// Read the exact already-injected Task claim. An observation stream
    /// cannot claim an execution failure and cannot hold another Task.
    pub fn claimed_final_counters_hold(
        &self,
        identity: TaskIdentity,
    ) -> Result<Option<RpcFaultClaim>, String> {
        let claim = self
            .claimed
            .lock()
            .map_err(|_| "Fault claim lock failed")?
            .get(&(
                QueryLifecycleFaultKind::TaskExecutionFailureHoldFinalCounters,
                identity.query_execution_id(),
            ))
            .filter(|claim| {
                claim.process_id == identity.worker_process_id()
                    && claim.inner.selected_task
                        == Some((identity.stage_id().get(), identity.task_id().get()))
            })
            .cloned();
        Self::active_hit(claim)
    }

    /// Directory Abort may observe a held header, never activate its grant.
    pub fn held_header(
        &self,
        node_execution: NodeExecutionRef,
    ) -> Result<Option<RpcFaultClaim>, String> {
        let claim = self
            .claimed
            .lock()
            .map_err(|_| "Fault claim lock failed")?
            .get(&(
                QueryLifecycleFaultKind::NodeExecutionHeaderBeforeWorkerHold,
                node_execution.query_execution_id(),
            ))
            .filter(|claim| claim.process_id == node_execution.worker_process_id())
            .cloned();
        Self::active_hit(claim)
    }

    fn active_hit(claim: Option<RpcFaultClaim>) -> Result<Option<RpcFaultClaim>, String> {
        let Some(claim) = claim else {
            return Ok(None);
        };
        let hit = claim
            .inner
            .hit
            .lock()
            .map_err(|_| "Fault hit lock failed")?
            .as_ref()
            .is_some_and(Result::is_ok);
        if hit && claim.cancellation().is_active() && !claim.action_ended()? {
            Ok(Some(claim))
        } else {
            Ok(None)
        }
    }

    /// Read after ingress shutdown and Worker exit. A missing receipt on
    /// one candidate must not be hidden by a successful hit on another.
    pub fn action_result(&self) -> Result<(), String> {
        self.failure
            .get()
            .map_or(Ok(()), |error| Err(error.clone()))
    }

    fn claim_inner(
        &self,
        kind: QueryLifecycleFaultKind,
        execution: QueryExecutionId,
        process: WorkerProcessId,
        persistent: bool,
        allow_dormant_visible_prefix: bool,
        task: Option<TaskIdentity>,
    ) -> Result<Option<RpcFaultClaim>, String> {
        self.try_claim(
            kind,
            execution,
            process,
            persistent,
            allow_dormant_visible_prefix,
            (task, None),
        )
        .inspect_err(|error| {
            self.failure.get_or_init(|| {
                format!(
                    "claim {} for {execution:?} on {process}: {error}",
                    kind.as_str()
                )
            });
        })
    }

    pub fn install_root_backings(
        &self,
        scope: &novarocks_dev_controls::scope::SessionScope,
    ) -> Result<(), String> {
        self.root_backings
            .set(crate::memory_test_control::RootBackings::bind(scope)?)
            .map_err(|_| "Root backing grants already installed".into())
    }

    pub fn release_root_backings(&self, directory: Option<&Path>) {
        if let Some(backings) = self.root_backings.get() {
            backings.release(directory);
        }
    }

    pub(crate) fn claim_memory(
        &self,
        task: TaskIdentity,
        point: novarocks_dev_controls::memory::MemoryPoint,
    ) -> Result<Option<(RpcFaultClaim, u64)>, String> {
        let claim = self.try_claim(
            QueryLifecycleFaultKind::TaskMemoryHold,
            task.query_execution_id(),
            task.worker_process_id(),
            false,
            false,
            (Some(task), Some(point)),
        )?;
        Ok(claim.map(|claim| {
            let bytes = claim
                .inner
                .memory_hold
                .expect("validated Task memory hold")
                .reserve_bytes;
            (claim, bytes)
        }))
    }

    pub(crate) fn has_memory_hold(&self) -> bool {
        self.faults.iter().any(|grant| grant.memory_hold.is_some())
    }

    fn try_claim(
        &self,
        kind: QueryLifecycleFaultKind,
        execution: QueryExecutionId,
        process: WorkerProcessId,
        persistent: bool,
        allow_dormant_visible_prefix: bool,
        (task, point): (
            Option<TaskIdentity>,
            Option<novarocks_dev_controls::memory::MemoryPoint>,
        ),
    ) -> Result<Option<RpcFaultClaim>, String> {
        if allow_dormant_visible_prefix
            && kind != QueryLifecycleFaultKind::TaskExecutionFailureAfterVisiblePrefix
        {
            return Err("dormant backend claim is restricted to the visible-prefix action".into());
        }
        let mut claimed = self.claimed.lock().map_err(|_| "Fault claim lock failed")?;
        if let Some(scope) = claimed.get(&(kind, execution)) {
            if !persistent
                || scope.inner.selected_task.is_some_and(|selected| {
                    task.map(|task| (task.stage_id().get(), task.task_id().get())) != Some(selected)
                })
                || scope.process_id != process
                || !scope.cancellation().is_active()
                || scope.action_ended()?
            {
                return Ok(None);
            }
            // A prior dormant reservation must not make ordinary persistent
            // claims bypass the exact activation requirement.
            if kind == QueryLifecycleFaultKind::TaskExecutionFailureAfterVisiblePrefix
                && !allow_dormant_visible_prefix
                && !visible_prefix_activation(&scope.inner.root, &scope.inner.binding)?
            {
                return Ok(None);
            }
            return Ok(Some(scope.clone()));
        }
        for grant in self
            .faults
            .iter()
            .filter(|grant| grant.kind == kind && grant.memory_hold.map(|hold| hold.point) == point)
        {
            if !grant.handle.cancellation().is_active()
                || grant.handle.cancellation().process() != ProcessBinding::Worker(process)
            {
                continue;
            }
            if !grant.bind
                && grant_retired(
                    &grant.root,
                    kind,
                    grant.backend_index,
                    &grant.statement_run_token,
                    &grant.target_session_id,
                    grant.handle.cancellation().launch_id(),
                    process,
                    &grant.ended,
                )?
            {
                continue;
            }
            let binding = match StatementExecutionBinding::read_private(&fault_binding_path(
                &grant.root,
                kind,
                grant.backend_index,
                &grant.statement_run_token,
            )) {
                Ok(binding) => binding,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(format!("read nominated Fault: {error}")),
            };
            if grant.bind
                || binding.target_session_id != grant.target_session_id
                || binding.statement_run_token != grant.statement_run_token
                || binding.backend_index != grant.backend_index
                || binding.execution().map_err(|error| error.to_string())? != execution
                || binding.process().map_err(|error| error.to_string())? != process
            {
                continue;
            }
            if action_ended(&grant.root, kind, &binding, &grant.ended)? {
                continue;
            }
            if kind == QueryLifecycleFaultKind::TaskExecutionFailureAfterVisiblePrefix
                && !allow_dormant_visible_prefix
                && !visible_prefix_activation(&grant.root, &binding)?
            {
                continue;
            }
            let selected_task = if grant.remote_writer_sender {
                let Some(task) = task else {
                    continue;
                };
                let selected = match StatementTaskBinding::read_private(
                    &fault_binding_path(
                        &grant.root,
                        kind,
                        grant.backend_index,
                        &grant.statement_run_token,
                    )
                    .with_extension("task.json"),
                ) {
                    Ok(selected) => selected,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(format!("read exact Task selection: {error}")),
                };
                if selected.statement != binding
                    || selected.stage_id != task.stage_id().get()
                    || selected.task_id != task.task_id().get()
                {
                    continue;
                }
                Some((selected.stage_id, selected.task_id))
            } else if matches!(
                kind,
                QueryLifecycleFaultKind::TaskExecutionFailureHoldFinalCounters
                    | QueryLifecycleFaultKind::TaskMemoryHold
                    | QueryLifecycleFaultKind::SplitConsumptionHold
                    | QueryLifecycleFaultKind::ConnectorReadReaderCloseHold
            ) {
                let Some(task) = task else {
                    continue;
                };
                Some((task.stage_id().get(), task.task_id().get()))
            } else {
                None
            };
            let scope = QueryLifecycleFaultScope {
                token: binding.statement_run_token.clone(),
                execution_id: execution,
                backend_index: grant.backend_index,
                process_id: process,
            };
            // Token transport only provides the selected target. Permission is
            // exclusively the exact role-bound once grant, claimed afterwards.
            let permission = grant
                .handle
                .claim_once(ProcessBinding::Worker(process))
                .map_err(|error| error.to_string())?;
            let scope = RpcFaultClaim {
                inner: Arc::new(Claimed {
                    failure: Arc::clone(&self.failure),
                    replay_barrier: grant.replay_barrier,
                    scope,
                    kind,
                    grant_id: grant.handle.grant_id().to_owned(),
                    binding,
                    selected_task,
                    memory_hold: grant.memory_hold,
                    ended: Arc::clone(&grant.ended),
                    root: grant.root.clone(),
                    permission: Mutex::new(permission),
                    hit: Mutex::new(None),
                    dropped_stream: std::sync::OnceLock::new(),
                }),
            };
            claimed.insert((kind, execution), scope.clone());
            return Ok(Some(scope));
        }
        Ok(None)
    }
    pub fn claim_receiver(
        &self,
        kind: QueryLifecycleFaultKind,
        execution: QueryExecutionId,
    ) -> Result<Option<RpcFaultClaim>, String> {
        let Some(process) = self
            .faults
            .iter()
            .find(|grant| grant.kind == kind)
            .and_then(|grant| match grant.handle.cancellation().process() {
                ProcessBinding::Worker(process) => Some(process),
                ProcessBinding::Coordinator(_) => None,
            })
        else {
            return Ok(None);
        };
        self.claim(kind, execution, process, false)
    }
    /// Before decoding, a single-use stream token is the only selector.
    /// The harness verifies the matching operation independently at completion.
    pub fn claim_ingress_receive(
        &self,
        token: &str,
    ) -> Result<Option<(RpcHoldClaim, QueryExecutionId)>, String> {
        let Some(grant) = self
            .holds
            .iter()
            .find(|grant| grant.action == "ingress-receive" && grant.token == token)
        else {
            return Ok(None);
        };
        let (Some(coordinator), ProcessBinding::Worker(worker)) =
            (grant.coordinator, grant.handle.cancellation().process())
        else {
            return Ok(None);
        };
        let node = NodeExecutionRef::new(grant.execution, coordinator, worker);
        Ok(self
            .claim_node_execution_hold("ingress-receive", node, Some(token))?
            .map(|claim| (claim, grant.execution)))
    }

    pub fn claim_node_execution_hold(
        &self,
        action: &str,
        node_execution: NodeExecutionRef,
        requested_token: Option<&str>,
    ) -> Result<Option<RpcHoldClaim>, String> {
        self.claim_node_execution_selected(action, node_execution, requested_token, None)
    }
    pub fn claim_node_execution_owner_panic(
        &self,
        node_execution: NodeExecutionRef,
        operation: novarocks_execution_types::TaskOperationId,
    ) -> Result<Option<RpcHoldClaim>, String> {
        self.claim_node_execution_selected(
            "node-execution-owner-panic-on-domain-advance",
            node_execution,
            None,
            Some(operation),
        )
    }
    pub fn claim_release_owner_panic(
        &self,
        node_execution: NodeExecutionRef,
        operation: novarocks_execution_types::TaskOperationId,
    ) -> Result<Option<RpcHoldClaim>, String> {
        self.claim_node_execution_selected(
            "node-execution-owner-panic-on-release",
            node_execution,
            None,
            Some(operation),
        )
    }
    pub fn claim_node_execution_work_failure(
        &self,
        node_execution: NodeExecutionRef,
        operation: novarocks_execution_types::TaskOperationId,
    ) -> Result<Option<RpcHoldClaim>, String> {
        self.claim_node_execution_selected(
            "node-execution-work-failure-on-domain-advance",
            node_execution,
            None,
            Some(operation),
        )
    }
    fn claim_node_execution_selected(
        &self,
        action: &str,
        node_execution: NodeExecutionRef,
        requested_token: Option<&str>,
        operation: Option<novarocks_execution_types::TaskOperationId>,
    ) -> Result<Option<RpcHoldClaim>, String> {
        let mut held_once = self
            .held_once
            .lock()
            .map_err(|_| "Hold claim lock failed")?;
        for (index, grant) in self.holds.iter().enumerate() {
            if held_once.contains(&index)
                || grant.action != action
                || grant.execution != node_execution.query_execution_id()
                || grant.coordinator != Some(node_execution.coordinator_process_id())
                || grant.trigger_operation != operation
                || requested_token.is_some_and(|token| token != grant.token)
                || grant.handle.cancellation().process()
                    != ProcessBinding::Worker(node_execution.worker_process_id())
                || !grant.handle.cancellation().is_active()
            {
                continue;
            }
            let permission = grant
                .handle
                .claim_once(ProcessBinding::Worker(node_execution.worker_process_id()))
                .map_err(|error| error.to_string())?;
            held_once.insert(index);
            return Ok(Some(RpcHoldClaim {
                token: grant.token.clone(),
                backend_index: grant.backend_index,
                process_id: node_execution.worker_process_id(),
                permission,
            }));
        }
        Ok(None)
    }
    pub fn claim_preparation_hold(
        &self,
        identity: TaskIdentity,
    ) -> Result<Option<RpcHoldClaim>, String> {
        self.claim_task_hold("preparation-hold", identity, None)
    }
    pub fn claim_prepared_failure_exit_hold(
        &self,
        identity: TaskIdentity,
    ) -> Result<Option<RpcHoldClaim>, String> {
        self.claim_task_hold("prepared-failure-exit-hold", identity, None)
    }
    pub fn claim_unused_create_hold(
        &self,
        identity: TaskIdentity,
        operation: novarocks_execution_types::TaskOperationId,
    ) -> Result<Option<RpcHoldClaim>, String> {
        self.claim_task_hold("unused-create-disposal-hold", identity, Some(operation))
    }
    fn claim_task_hold(
        &self,
        action: &str,
        identity: TaskIdentity,
        operation: Option<novarocks_execution_types::TaskOperationId>,
    ) -> Result<Option<RpcHoldClaim>, String> {
        let mut held_once = self
            .held_once
            .lock()
            .map_err(|_| "Hold claim lock failed")?;
        for (index, grant) in self.holds.iter().enumerate() {
            if held_once.contains(&index)
                || grant.action != action
                || grant.execution != identity.query_execution_id()
                || grant.trigger_operation != operation
                || grant.task != Some((identity.stage_id().get(), identity.task_id().get()))
                || grant.handle.cancellation().process()
                    != ProcessBinding::Worker(identity.worker_process_id())
                || !grant.handle.cancellation().is_active()
            {
                continue;
            }
            let permission = grant
                .handle
                .claim_once(ProcessBinding::Worker(identity.worker_process_id()))
                .map_err(|error| error.to_string())?;
            held_once.insert(index);
            return Ok(Some(RpcHoldClaim {
                token: grant.token.clone(),
                backend_index: grant.backend_index,
                process_id: identity.worker_process_id(),
                permission,
            }));
        }
        Ok(None)
    }
    pub fn arm_restart(
        &self,
        node_execution: novarocks_execution_types::task_execution::identity::NodeExecutionRef,
        claim: RpcFaultClaim,
    ) {
        self.restart
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(node_execution, claim);
    }
    pub fn restart_claim(
        &self,
        node_execution: novarocks_execution_types::task_execution::identity::NodeExecutionRef,
    ) -> Option<RpcFaultClaim> {
        self.restart
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(&node_execution)
            .filter(|claim| claim.cancellation().is_active())
            .cloned()
    }
    pub fn disarm_restart(
        &self,
        node_execution: novarocks_execution_types::task_execution::identity::NodeExecutionRef,
    ) {
        self.restart
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&node_execution);
    }
}

fn action_ended(
    root: &Path,
    kind: QueryLifecycleFaultKind,
    binding: &StatementExecutionBinding,
    ended: &AtomicBool,
) -> Result<bool, String> {
    if ended.load(Ordering::Acquire) {
        return Ok(true);
    }
    let path = fault_binding_path(
        root,
        kind,
        binding.backend_index,
        &binding.statement_run_token,
    )
    .with_extension("end.json");
    let record = match StatementExecutionBinding::read_private(&path) {
        Ok(record) => record,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(format!("read exact Action end: {error}")),
    };
    if record != *binding {
        return Err("Action end names another session/process/statement/execution".into());
    }
    // Ending a finite action is irreversible even if its transport disappears.
    // It releases injection only; the normal Worker still decides its request.
    ended.store(true, Ordering::Release);
    Ok(true)
}

fn visible_prefix_activation(
    root: &Path,
    binding: &StatementExecutionBinding,
) -> Result<bool, String> {
    let path = fault_binding_path(
        root,
        QueryLifecycleFaultKind::TaskExecutionFailureAfterVisiblePrefix,
        binding.backend_index,
        &binding.statement_run_token,
    )
    .with_extension("enable.json");
    let enabled = match StatementExecutionBinding::read_private(&path) {
        Ok(enabled) => enabled,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(format!("read deferred Action activation: {error}")),
    };
    if enabled != *binding {
        return Err("deferred Action activation names a foreign execution".into());
    }
    Ok(true)
}

pub mod testkit;
#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use novarocks_dev_controls::liveness::{PreparedRoleSession, RunnerSession};
    use novarocks_dev_controls::session::{DomainGrant, SessionDeclaration, SessionRole};
    use std::time::Duration;

    fn statement_input(
        nomination: &StatementWorkNomination,
        launch_id: &str,
        sql: &str,
    ) -> StatementInputNomination {
        use sha2::{Digest, Sha256};
        StatementInputNomination {
            target_session_id: nomination.target_session_id.clone(),
            target_launch_id: launch_id.into(),
            statement_run_token: nomination.statement_run_token.clone(),
            coordinator_process_id: nomination.coordinator_process_id.clone(),
            session_key: nomination.session_key,
            sql_sha256: Sha256::digest(sql.as_bytes()).into(),
        }
    }

    use super::testkit::*;
    fn retirement_value(
        fixture: &Controlled,
        kind: QueryLifecycleFaultKind,
        index: usize,
        token: &str,
    ) -> serde_json::Value {
        serde_json::json!({
            "schema_version": 1,
            "event": "grant-retired",
            "domain": "native",
            "action": kind.as_str(),
            "target_session_id": fixture.runner.declaration().session_id,
            "target_launch_id": fixture.runner.declaration().launch_id,
            "statement_run_token": token,
            "backend_index": index,
            "worker_process_id": fixture.process.to_string(),
        })
    }
    fn write_private_test_bytes(path: &Path, bytes: &[u8]) {
        use std::io::Write;
        let mut options = std::fs::OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(path).unwrap();
        file.write_all(bytes).unwrap();
        file.sync_all().unwrap();
    }
    fn retire_fixture(fixture: &Controlled, kind: QueryLifecycleFaultKind) -> PathBuf {
        let path = fault_binding_path(fixture.directory.path(), kind, 0, &fixture.token)
            .with_extension("retired.json");
        write_private_test_bytes(
            &path,
            &serde_json::to_vec(&retirement_value(fixture, kind, 0, &fixture.token)).unwrap(),
        );
        path
    }
    #[test]
    fn join_publication_action_requires_exact_task_selection_before_claim() {
        let directory = tempfile::tempdir().unwrap();
        for selected in [false, true] {
            let process = novarocks_cluster_types::testkit::worker_process_id();
            let mut parameters = serde_json::json!({"action":"join-build-before-publish-hold","root":directory.path(),"backend_index":0,"statement_run_token":"json-mark","target_session_id":"mark-action"});
            if selected {
                parameters["task_selector"] = serde_json::json!("left-mark-build");
            }
            let declaration = SessionDeclaration {
                schema_version: 1,
                session_id: "mark-action".into(),
                launch_id: process.to_string(),
                role: SessionRole::Worker,
                lifetime_millis: 10_000,
                liveness_socket: directory.path().join(format!("{selected}.sock")),
                handshake_secret: "01234567890123456789012345678901".into(),
                domain_grants: vec![DomainGrant {
                    domain: "native".into(),
                    grant_id: "mark".into(),
                    parameters,
                }],
            };
            let path = directory.path().join(format!("{selected}.json"));
            declaration.write_private(&path).unwrap();
            let mut runner = RunnerSession::start(declaration).unwrap();
            let mut role = PreparedRoleSession::read_and_claim(&path, SessionRole::Worker)
                .unwrap()
                .bind(ProcessBinding::Worker(process))
                .unwrap();
            let controls = RpcTestControls::from_grants(role.scope().grants_for("native"));
            if selected {
                let controls = controls.unwrap();
                let execution =
                    QueryExecutionId::new(QueryId::new(123, 456), AttemptId::new(1).unwrap())
                        .unwrap();
                let stage = novarocks_execution_types::StageId::new(1).unwrap();
                let task = TaskIdentity::new(
                    execution,
                    stage,
                    novarocks_execution_types::TaskId::new(2).unwrap(),
                    process,
                );
                let kind = QueryLifecycleFaultKind::JoinBuildBeforePublishHold;
                let binding = StatementExecutionBinding::new(
                    "mark-action".into(),
                    "json-mark".into(),
                    0,
                    process,
                    execution,
                )
                .unwrap();
                let binding_path = fault_binding_path(directory.path(), kind, 0, "json-mark");
                binding.write_private(&binding_path).unwrap();
                assert!(controls.claim_task(kind, task, true).unwrap().is_none());
                StatementTaskBinding::new(
                    binding,
                    stage,
                    task.task_id(),
                    novarocks_cluster_types::testkit::worker_process_id(),
                )
                .unwrap()
                .write_private(&binding_path.with_extension("task.json"))
                .unwrap();
                let foreign = TaskIdentity::new(
                    execution,
                    stage,
                    novarocks_execution_types::TaskId::new(3).unwrap(),
                    process,
                );
                assert!(controls.claim_task(kind, foreign, true).unwrap().is_none());
                assert!(controls.claim_task(kind, task, true).unwrap().is_some());
                assert!(controls.claim_task(kind, foreign, true).unwrap().is_none());
            } else {
                assert!(
                    controls
                        .err()
                        .unwrap()
                        .contains("exact left-mark-build Task selector")
                );
            }
            runner.end_and_join().unwrap();
            role.close_and_join().unwrap();
        }
    }

    #[test]
    fn unbound_retirement_never_invents_execution_and_rejects_a_late_binding() {
        let kind = QueryLifecycleFaultKind::CreateTaskAckDrop;
        let fixture = controlled(kind.as_str());
        let binding_path = fault_binding_path(fixture.directory.path(), kind, 0, &fixture.token);
        let retired = retire_fixture(&fixture, kind);
        let value: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&retired).unwrap()).unwrap();
        assert_eq!(value.as_object().unwrap().len(), 9);
        assert!(value.get("query_id_hi").is_none());
        assert!(value.get("binding").is_none());
        assert!(
            fixture
                .controls
                .claim(kind, fixture.execution, fixture.process, true)
                .unwrap()
                .is_none()
        );
        assert!(!binding_path.exists());
        assert!(!binding_path.with_extension("hit.json").exists());
        assert!(fixture.role.scope().observations().is_empty());

        // A late real target refinement is data; it cannot revive permission.
        bind_fixture(&fixture, kind);
        assert!(
            fixture
                .controls
                .claim(kind, fixture.execution, fixture.process, true)
                .unwrap()
                .is_none()
        );
        std::fs::remove_file(&retired).unwrap();
        assert!(
            fixture
                .controls
                .claim(kind, fixture.execution, fixture.process, true)
                .unwrap()
                .is_none()
        );
        assert!(fixture.role.scope().observations().is_empty());
        assert!(!binding_path.with_extension("hit.json").exists());
        assert!(fixture.role.scope().is_active());
    }
    #[test]
    fn retiring_unbound_statement_keeps_another_predeclared_token_available() {
        let kind = QueryLifecycleFaultKind::CreateTaskAckDrop;
        let fixture = controlled_with_follow_up(kind.as_str(), true);
        retire_fixture(&fixture, kind);
        assert!(
            fixture
                .controls
                .claim(kind, fixture.execution, fixture.process, true)
                .unwrap()
                .is_none()
        );
        let next_execution =
            QueryExecutionId::new(QueryId::new(71, 74), AttemptId::new(1).unwrap()).unwrap();
        let next_token = format!("{}-next", fixture.token);
        let next_path = fault_binding_path(fixture.directory.path(), kind, 0, &next_token);
        StatementExecutionBinding::new(
            "rpc-tests".into(),
            next_token.clone(),
            0,
            fixture.process,
            next_execution,
        )
        .unwrap()
        .write_private(&next_path)
        .unwrap();
        let claim = fixture
            .controls
            .claim(kind, next_execution, fixture.process, true)
            .unwrap()
            .unwrap();
        assert_eq!(claim.token, next_token);
        assert_eq!(claim.execution_id, next_execution);
        assert!(!claim.action_ended().unwrap());
        claim.record_hit().unwrap();
        assert!(next_path.with_extension("hit.json").exists());
        assert!(!next_path.with_extension("retired.json").exists());
        assert!(fixture.role.scope().is_active());
        let events = fixture.role.scope().observations();
        assert!(events.iter().all(|event| event.grant_id == "second-action"));
        assert_eq!(
            events.iter().filter(|event| event.event == "hit").count(),
            1
        );
    }
    #[test]
    fn retiring_a_cached_claim_prevents_its_first_hit_irreversibly() {
        let kind = QueryLifecycleFaultKind::CreateTaskAckDrop;
        let fixture = controlled(kind.as_str());
        bind_fixture(&fixture, kind);
        let claim = fixture
            .controls
            .claim(kind, fixture.execution, fixture.process, true)
            .unwrap()
            .unwrap();
        let retired = retire_fixture(&fixture, kind);
        let error = claim.record_hit().unwrap_err();
        assert!(error.contains("ended before a new hit"));
        assert!(claim.action_ended().unwrap());
        assert!(
            fixture
                .controls
                .claim(kind, fixture.execution, fixture.process, true)
                .unwrap()
                .is_none()
        );
        std::fs::remove_file(retired).unwrap();
        assert_eq!(claim.record_hit().unwrap_err(), error);
        assert_eq!(claim.clone().record_hit().unwrap_err(), error);
        assert!(
            fixture
                .role
                .scope()
                .observations()
                .iter()
                .all(|event| event.event != "hit")
        );
        assert!(
            !fault_binding_path(fixture.directory.path(), kind, 0, &fixture.token)
                .with_extension("hit.json")
                .exists()
        );
        assert!(fixture.role.scope().is_active());
    }
    #[test]
    fn retired_frozen_nomination_cannot_publish_prefer_or_spend_bind_permission() {
        let kind = QueryLifecycleFaultKind::RestartAfterNodeExecutionCreationHeader;
        let fixture = controlled(kind.as_str());
        let declaration = SessionDeclaration {
            schema_version: 1,
            session_id: "retirement-fe".into(),
            launch_id: fixture.coordinator.to_string(),
            role: SessionRole::Coordinator,
            lifetime_millis: 10_000,
            liveness_socket: fixture.directory.path().join("retire-fe.sock"),
            handshake_secret: "01234567890123456789012345678901".into(),
            domain_grants: vec![DomainGrant {
                domain: "native".into(),
                grant_id: "exact-bind".into(),
                parameters: serde_json::json!({"action":format!("bind-{}", kind.as_str()),"root":fixture.directory.path(),"backend_index":0,"statement_run_token":fixture.token,"target_session_id":"rpc-tests","target_process_receipt":fixture.runner.process_receipt_path()}),
            }],
        };
        let path = fixture.directory.path().join("retire-fe.json");
        declaration.write_private(&path).unwrap();
        let mut runner = RunnerSession::start(declaration).unwrap();
        let mut role = PreparedRoleSession::read_and_claim(&path, SessionRole::Coordinator)
            .unwrap()
            .bind(ProcessBinding::Coordinator(fixture.coordinator))
            .unwrap();
        let grants = role.scope().grants_for("native");
        let controls = RpcBindings::from_grants(grants.clone()).unwrap();
        let nomination = StatementWorkNomination {
            target_session_id: "retirement-fe".into(),
            statement_run_token: fixture.token.clone(),
            coordinator_process_id: fixture.coordinator.to_string(),
            session_key: 1,
            statement_generation: 1,
        };
        let input = statement_input(&nomination, role.scope().launch_id(), "SELECT 1");
        controls.pin_statement_input(&input).unwrap();
        controls.nominate_statement(&input, &nomination).unwrap();
        assert_eq!(
            controls
                .preferred_worker_process(&nomination, fixture.execution)
                .unwrap(),
            Some(fixture.process)
        );
        let retired = retire_fixture(&fixture, kind);
        assert_eq!(
            controls
                .publish_nominated_binding(&nomination, fixture.process, fixture.execution)
                .unwrap(),
            0
        );
        assert_eq!(
            controls
                .preferred_worker_process(&nomination, fixture.execution)
                .unwrap(),
            None
        );
        std::fs::remove_file(retired).unwrap();
        let input = statement_input(&nomination, role.scope().launch_id(), "SELECT 1");
        controls.pin_statement_input(&input).unwrap();
        controls.nominate_statement(&input, &nomination).unwrap();
        assert_eq!(
            controls
                .publish_nominated_binding(&nomination, fixture.process, fixture.execution)
                .unwrap(),
            0
        );
        assert_eq!(
            controls
                .preferred_worker_process(&nomination, fixture.execution)
                .unwrap(),
            None
        );
        let changed = StatementWorkNomination {
            statement_generation: 2,
            ..nomination.clone()
        };
        assert!(
            controls
                .nominate_statement(
                    &statement_input(&changed, role.scope().launch_id(), "SELECT 1"),
                    &changed
                )
                .is_err()
        );
        assert!(
            controls
                .publish_nominated_binding(&changed, fixture.process, fixture.execution)
                .is_err()
        );
        assert!(!controls.has_publications());
        assert!(role.scope().observations().is_empty());
        let target = fault_binding_path(fixture.directory.path(), kind, 0, &fixture.token);
        assert!(!target.exists());
        assert!(!target.with_extension("hit.json").exists());
        // The common once permission is still unspent. This direct mechanism
        // probe does not run the RPC action, which remains retired.
        grants[0]
            .claim_once(ProcessBinding::Coordinator(fixture.coordinator))
            .unwrap();
        assert!(role.scope().is_active());
        runner.end_and_join().unwrap();
        role.close_and_join().unwrap();
    }
    #[test]
    fn foreign_retirement_records_are_rejected_without_spending_permission() {
        let kind = QueryLifecycleFaultKind::CreateTaskAckDrop;
        for (field, wrong) in [
            ("target_session_id", serde_json::json!("foreign-session")),
            ("target_launch_id", serde_json::json!("foreign-launch")),
            (
                "worker_process_id",
                serde_json::json!(
                    novarocks_cluster_types::testkit::worker_process_id().to_string()
                ),
            ),
            ("statement_run_token", serde_json::json!("foreign-token")),
            ("action", serde_json::json!("task-status-subscription-drop")),
            ("backend_index", serde_json::json!(1)),
            ("schema_version", serde_json::json!(2)),
            ("event", serde_json::json!("hit")),
            ("domain", serde_json::json!("execution-observation")),
            ("extra", serde_json::json!("not-allowed")),
        ] {
            let fixture = controlled(kind.as_str());
            let mut value = retirement_value(&fixture, kind, 0, &fixture.token);
            value[field] = wrong;
            let path = fault_binding_path(fixture.directory.path(), kind, 0, &fixture.token)
                .with_extension("retired.json");
            write_private_test_bytes(&path, &serde_json::to_vec(&value).unwrap());
            assert!(
                fixture
                    .controls
                    .claim(kind, fixture.execution, fixture.process, false)
                    .is_err(),
                "foreign field {field} accepted"
            );
            assert!(fixture.role.scope().observations().is_empty());
            std::fs::remove_file(path).unwrap();
            bind_fixture(&fixture, kind);
            let claim = fixture
                .controls
                .claim(kind, fixture.execution, fixture.process, false)
                .unwrap()
                .unwrap();
            claim.record_hit().unwrap();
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
        }
    }
    #[test]
    #[cfg(unix)]
    fn unsafe_retirement_files_reject_without_claim_and_identical_replay_stays_retired() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let kind = QueryLifecycleFaultKind::CreateTaskAckDrop;
        for invalid in ["public", "symlink", "oversized", "partial"] {
            let fixture = controlled(kind.as_str());
            let path = fault_binding_path(fixture.directory.path(), kind, 0, &fixture.token)
                .with_extension("retired.json");
            let value =
                serde_json::to_vec(&retirement_value(&fixture, kind, 0, &fixture.token)).unwrap();
            match invalid {
                "public" => {
                    write_private_test_bytes(&path, &value);
                    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644))
                        .unwrap();
                }
                "symlink" => {
                    let target = fixture.directory.path().join("retirement-target.json");
                    write_private_test_bytes(&target, &value);
                    symlink(target, &path).unwrap();
                }
                "oversized" => write_private_test_bytes(&path, &[b' '; 4097]),
                "partial" => write_private_test_bytes(&path, b"{"),
                _ => unreachable!(),
            }
            assert!(
                fixture
                    .controls
                    .claim(kind, fixture.execution, fixture.process, false)
                    .is_err(),
                "{invalid} retirement accepted"
            );
            assert!(fixture.role.scope().observations().is_empty());
            std::fs::remove_file(path).unwrap();
            bind_fixture(&fixture, kind);
            fixture
                .controls
                .claim(kind, fixture.execution, fixture.process, false)
                .unwrap()
                .unwrap()
                .record_hit()
                .unwrap();
        }
        let fixture = controlled(kind.as_str());
        let path = retire_fixture(&fixture, kind);
        assert!(
            fixture
                .controls
                .claim(kind, fixture.execution, fixture.process, true)
                .unwrap()
                .is_none()
        );
        std::fs::remove_file(&path).unwrap();
        write_private_test_bytes(
            &path,
            &serde_json::to_vec(&retirement_value(&fixture, kind, 0, &fixture.token)).unwrap(),
        );
        assert!(
            fixture
                .controls
                .claim(kind, fixture.execution, fixture.process, true)
                .unwrap()
                .is_none()
        );
        assert!(fixture.role.scope().observations().is_empty());
        assert!(fixture.role.scope().is_active());
    }
    #[test]
    fn published_hit_does_not_hide_failed_staging_cleanup_or_a_failed_peer() {
        let kind = QueryLifecycleFaultKind::CreateTaskAckDrop;
        let first = controlled(kind.as_str());
        let second = controlled(kind.as_str());
        for fixture in [&first, &second] {
            bind_fixture(fixture, kind);
            let claim = fixture
                .controls
                .claim(kind, fixture.execution, fixture.process, false)
                .unwrap()
                .unwrap();
            if std::ptr::eq(fixture, &first) {
                claim.record_hit().unwrap();
            } else {
                claim
                    .record_hit_once(|_| Err(std::io::Error::other("cleanup failed")))
                    .unwrap_err();
                assert!(claim.record_hit().unwrap_err().contains("cleanup failed"));
            }
            assert!(
                fault_binding_path(fixture.directory.path(), kind, 0, &fixture.token)
                    .with_extension("hit.json")
                    .is_file()
            );
        }
        first.controls.action_result().unwrap();
        assert!(
            second
                .controls
                .action_result()
                .unwrap_err()
                .contains("cleanup failed")
        );
    }

    #[test]
    fn action_error_before_claim_remains_visible_at_shutdown() {
        let kind = QueryLifecycleFaultKind::CreateTaskAckDrop;
        let fixture = controlled(kind.as_str());
        let path = fault_binding_path(fixture.directory.path(), kind, 0, &fixture.token);
        write_private_test_bytes(&path, b"{");
        let error = fixture
            .controls
            .claim(kind, fixture.execution, fixture.process, false)
            .unwrap_err();
        assert!(
            fixture
                .controls
                .action_result()
                .unwrap_err()
                .contains(&error)
        );
    }

    #[test]
    fn failed_private_hit_publication_remains_failed_after_io_condition_is_removed() {
        let kind = QueryLifecycleFaultKind::CreateTaskAckDrop;
        let fixture = controlled(kind.as_str());
        bind_fixture(&fixture, kind);
        let claim = fixture
            .controls
            .claim(kind, fixture.execution, fixture.process, false)
            .unwrap()
            .unwrap();
        let hit = fault_binding_path(fixture.directory.path(), kind, 0, &fixture.token)
            .with_extension("hit.json");
        let staging = hit.with_extension("pending");
        // Fail the atomic publication after the complete private staging write.
        std::fs::create_dir(&hit).unwrap();
        let first = claim.record_hit().unwrap_err();
        assert!(first.contains("publish completed Action hit"));
        assert!(
            fixture
                .controls
                .action_result()
                .unwrap_err()
                .contains(&first)
        );
        assert!(hit.is_dir());
        assert!(staging.is_file());
        std::fs::remove_dir(&hit).unwrap();
        std::fs::remove_file(&staging).unwrap();
        // The same retained claim and its clone must return the original error,
        // even though a new publication would now be able to succeed.
        assert_eq!(claim.record_hit().unwrap_err(), first);
        assert_eq!(claim.clone().record_hit().unwrap_err(), first);
        assert!(!hit.exists());
        assert!(!staging.exists());
        assert!(fixture.role.scope().is_active());
        assert_eq!(
            fixture
                .role
                .scope()
                .observations()
                .iter()
                .filter(|event| event.event == "hit" && event.grant_id == "one-action")
                .count(),
            1
        );
    }

    #[test]
    fn ending_one_action_keeps_a_different_predeclared_statement_available() {
        let kind = QueryLifecycleFaultKind::CreateTaskBeforeWorkerHold;
        let fixture = controlled_with_follow_up(kind.as_str(), true);
        let first_binding = bind_fixture(&fixture, kind);
        let next_token = format!("{}-next", fixture.token);
        let next_execution =
            QueryExecutionId::new(QueryId::new(71, 74), AttemptId::new(1).unwrap()).unwrap();
        let next_binding = StatementExecutionBinding::new(
            "rpc-tests".into(),
            next_token.clone(),
            0,
            fixture.process,
            next_execution,
        )
        .unwrap();
        let next_path = fault_binding_path(fixture.directory.path(), kind, 0, &next_token);
        next_binding.write_private(&next_path).unwrap();
        let original_next = std::fs::read(&next_path).unwrap();
        let first = fixture
            .controls
            .claim(kind, fixture.execution, fixture.process, true)
            .unwrap()
            .unwrap();
        first.record_hit().unwrap();
        let end = end_fixture(&fixture, kind, &first_binding);
        assert!(
            fixture
                .controls
                .claim(kind, fixture.execution, fixture.process, true)
                .unwrap()
                .is_none()
        );
        assert!(first.action_ended().unwrap());
        assert!(fixture.role.scope().is_active());
        assert!(
            fixture
                .role
                .scope()
                .observations()
                .iter()
                .all(|event| event.grant_id != "second-action")
        );
        assert_eq!(std::fs::read(&next_path).unwrap(), original_next);
        let second = fixture
            .controls
            .claim(kind, next_execution, fixture.process, false)
            .unwrap()
            .unwrap();
        assert_eq!(second.token, next_token);
        assert_eq!(second.execution_id, next_execution);
        assert_eq!(second.process_id, fixture.process);
        assert!(!second.action_ended().unwrap());
        second.record_hit().unwrap();
        assert!(fixture.role.scope().is_active());
        assert!(end.exists());
        assert!(!next_path.with_extension("end.json").exists());
        assert_eq!(
            fixture
                .role
                .scope()
                .observations()
                .iter()
                .filter(|event| event.event == "hit" && event.grant_id == "second-action")
                .count(),
            1
        );
        assert!(
            fixture
                .controls
                .claim(kind, next_execution, fixture.process, false)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn exact_end_is_irreversible_for_fresh_and_cached_claims_without_ending_role() {
        let kind = QueryLifecycleFaultKind::CreateTaskBeforeWorkerHold;
        for previously_claimed in [false, true] {
            let fixture = controlled(kind.as_str());
            let binding = bind_fixture(&fixture, kind);
            let claim = previously_claimed.then(|| {
                fixture
                    .controls
                    .claim(kind, fixture.execution, fixture.process, true)
                    .unwrap()
                    .unwrap()
            });
            let path = end_fixture(&fixture, kind, &binding);
            assert!(
                fixture
                    .controls
                    .claim(kind, fixture.execution, fixture.process, true)
                    .unwrap()
                    .is_none()
            );
            std::fs::remove_file(path).unwrap();
            assert!(
                fixture
                    .controls
                    .claim(kind, fixture.execution, fixture.process, true)
                    .unwrap()
                    .is_none()
            );
            if let Some(claim) = claim {
                assert!(claim.action_ended().unwrap());
            }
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
    }
    #[test]
    fn foreign_end_cannot_consume_the_exact_action_permission() {
        let kind = QueryLifecycleFaultKind::CreateTaskBeforeWorkerHold;
        let fixture = controlled(kind.as_str());
        let binding = bind_fixture(&fixture, kind);
        let mut foreign = binding.clone();
        foreign.attempt_id += 1;
        let path = end_fixture(&fixture, kind, &foreign);
        assert!(
            fixture
                .controls
                .claim(kind, fixture.execution, fixture.process, true)
                .unwrap_err()
                .contains("another session/process/statement/execution")
        );
        assert!(fixture.role.scope().observations().is_empty());
        std::fs::remove_file(path).unwrap();
        assert!(
            fixture
                .controls
                .claim(kind, fixture.execution, fixture.process, true)
                .unwrap()
                .is_some()
        );
    }
    #[test]
    fn scoped_rpc_fault_matches_exact_statement_execution_process_and_claims_once() {
        let fixture = controlled("create-task-ack-drop");
        let kind = QueryLifecycleFaultKind::CreateTaskAckDrop;
        StatementExecutionBinding::new(
            "rpc-tests".into(),
            fixture.token.clone(),
            0,
            fixture.process,
            fixture.execution,
        )
        .unwrap()
        .write_private(&fault_binding_path(
            fixture.directory.path(),
            kind,
            0,
            &fixture.token,
        ))
        .unwrap();
        let other =
            QueryExecutionId::new(QueryId::new(71, 73), AttemptId::new(2).unwrap()).unwrap();
        assert!(
            fixture
                .controls
                .claim(kind, other, fixture.process, false)
                .unwrap()
                .is_none()
        );
        assert!(
            fixture
                .controls
                .claim(
                    kind,
                    fixture.execution,
                    novarocks_cluster_types::testkit::worker_process_id(),
                    false
                )
                .unwrap()
                .is_none()
        );
        assert!(fixture.role.scope().observations().is_empty());
        let claim = fixture
            .controls
            .claim(kind, fixture.execution, fixture.process, false)
            .unwrap()
            .unwrap();
        let binding_path = fault_binding_path(fixture.directory.path(), kind, 0, &fixture.token);
        let hit_path = binding_path.with_extension("hit.json");
        assert!(!hit_path.exists());
        claim.record_hit().unwrap();
        let receipt: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&hit_path).unwrap()).unwrap();
        assert_eq!(receipt["event"], "hit");
        assert_eq!(receipt["action"], kind.as_str());
        assert_eq!(
            receipt["binding"],
            serde_json::from_slice::<serde_json::Value>(&std::fs::read(&binding_path).unwrap())
                .unwrap()
        );
        let original = std::fs::read(&hit_path).unwrap();
        claim.record_hit().unwrap();
        assert_eq!(std::fs::read(hit_path).unwrap(), original);
        assert!(!binding_path.with_extension("hit.pending").exists());
        assert!(
            fixture
                .controls
                .claim(kind, fixture.execution, fixture.process, false)
                .unwrap()
                .is_none()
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
    }
    #[test]
    fn fault_transport_from_another_session_or_statement_does_not_consume_permission() {
        for (session, wrong_token) in [("old-session", false), ("rpc-tests", true)] {
            let fixture = controlled("create-task-ack-drop");
            let kind = QueryLifecycleFaultKind::CreateTaskAckDrop;
            StatementExecutionBinding::new(
                session.into(),
                if wrong_token {
                    "another-statement".into()
                } else {
                    fixture.token.clone()
                },
                0,
                fixture.process,
                fixture.execution,
            )
            .unwrap()
            .write_private(&fault_binding_path(
                fixture.directory.path(),
                kind,
                0,
                &fixture.token,
            ))
            .unwrap();
            assert!(
                fixture
                    .controls
                    .claim(kind, fixture.execution, fixture.process, false)
                    .unwrap()
                    .is_none()
            );
            assert!(fixture.role.scope().observations().is_empty());
        }
    }
    #[test]
    fn frozen_remote_writer_selection_narrows_both_actual_claims_and_keeps_root_unspent() {
        let fixture = controlled_options("task-execution-failure", false, false, 10_000, true);
        let kinds = [
            QueryLifecycleFaultKind::TaskExecutionFailure,
            QueryLifecycleFaultKind::CreateTaskBeforeWorkerHold,
        ];
        let grants = kinds.iter().enumerate().map(|(i, kind)| DomainGrant {
            domain: "native".into(), grant_id: format!("bind-{i}"),
            parameters: serde_json::json!({"action":format!("bind-{}",kind.as_str()),
                "root":fixture.directory.path(),"backend_index":0,"statement_run_token":fixture.token,
                "target_session_id":"rpc-tests","target_process_receipt":fixture.runner.process_receipt_path(),
                "task_selector":"remote-writer-sender"}),
        }).collect();
        let declaration = SessionDeclaration {
            schema_version: 1,
            session_id: "coordinator-selected-writer".into(),
            launch_id: fixture.coordinator.to_string(),
            role: SessionRole::Coordinator,
            lifetime_millis: 10_000,
            liveness_socket: fixture.directory.path().join("selected-coordinator.sock"),
            handshake_secret: "01234567890123456789012345678901".into(),
            domain_grants: grants,
        };
        let path = fixture.directory.path().join("selected-coordinator.json");
        declaration.write_private(&path).unwrap();
        let mut runner = RunnerSession::start(declaration).unwrap();
        let mut role = PreparedRoleSession::read_and_claim(&path, SessionRole::Coordinator)
            .unwrap()
            .bind(ProcessBinding::Coordinator(fixture.coordinator))
            .unwrap();
        let controls = RpcBindings::from_grants(role.scope().grants_for("native")).unwrap();
        let nomination = StatementWorkNomination {
            target_session_id: "coordinator-selected-writer".into(),
            statement_run_token: fixture.token.clone(),
            coordinator_process_id: fixture.coordinator.to_string(),
            session_key: 1,
            statement_generation: 1,
        };
        let input = statement_input(
            &nomination,
            role.scope().launch_id(),
            "INSERT INTO t SELECT * FROM s",
        );
        controls.pin_statement_input(&input).unwrap();
        controls.nominate_statement(&input, &nomination).unwrap();
        let selected = task(&fixture, 2);
        let root_on_same_backend = task(&fixture, 1);
        assert!(controls.needs_remote_writer_selection(&nomination).unwrap());
        assert_eq!(
            controls
                .publish_nominated_binding(&nomination, fixture.process, fixture.execution)
                .unwrap(),
            0
        );
        for kind in kinds {
            assert!(
                fixture
                    .controls
                    .claim_task(kind, selected, false)
                    .unwrap()
                    .is_none()
            );
        }
        assert_eq!(
            controls
                .publish_nominated_writer_task(
                    &nomination,
                    TaskIdentity::new(
                        fixture.execution,
                        selected.stage_id(),
                        selected.task_id(),
                        novarocks_cluster_types::testkit::worker_process_id()
                    ),
                    novarocks_cluster_types::testkit::worker_process_id()
                )
                .unwrap(),
            0,
            "an unselected candidate process consumes no bind grant"
        );
        assert!(role.scope().observations().is_empty());
        let destination = novarocks_cluster_types::testkit::worker_process_id();
        assert_eq!(
            controls
                .publish_nominated_writer_task(&nomination, selected, destination)
                .unwrap(),
            2
        );
        assert!(!controls.needs_remote_writer_selection(&nomination).unwrap());
        // A later attempt cannot redirect the same finite statement selection.
        let pins = || {
            controls
                .nominations()
                .iter()
                .map(|pin| {
                    (
                        pin.input.clone(),
                        pin.statement.clone(),
                        pin.selected_writer_task,
                    )
                })
                .collect::<Vec<_>>()
        };
        let bindings = || {
            kinds
                .iter()
                .flat_map(|kind| {
                    let path =
                        fault_binding_path(fixture.directory.path(), *kind, 0, &fixture.token);
                    [path.clone(), path.with_extension("task.json")]
                })
                .map(|path| std::fs::read(path).unwrap())
                .collect::<Vec<_>>()
        };
        let hits = || {
            [
                role.scope()
                    .observations()
                    .iter()
                    .filter(|event| event.event == "hit")
                    .count(),
                fixture
                    .role
                    .scope()
                    .observations()
                    .iter()
                    .filter(|event| event.event == "hit")
                    .count(),
            ]
        };
        let original_pins = pins();
        let original_bindings = bindings();
        let original_hits = hits();
        let later_task = TaskIdentity::new(
            QueryExecutionId::new(fixture.execution.query_id(), AttemptId::new(2).unwrap())
                .unwrap(),
            selected.stage_id(),
            novarocks_execution_types::TaskId::new(31).unwrap(),
            fixture.process,
        );
        assert_eq!(
            controls
                .publish_nominated_writer_task(&nomination, later_task, destination)
                .unwrap(),
            0
        );
        assert_eq!(pins(), original_pins);
        assert_eq!(bindings(), original_bindings);
        assert_eq!(hits(), original_hits);
        assert!(
            controls
                .nominations()
                .iter()
                .all(|pin| pin.selected_writer_task == Some(selected))
        );

        for kind in kinds {
            let path = fault_binding_path(fixture.directory.path(), kind, 0, &fixture.token);
            let narrowing =
                StatementTaskBinding::read_private(&path.with_extension("task.json")).unwrap();
            assert_eq!(narrowing.stage_id, selected.stage_id().get());
            assert_eq!(narrowing.task_id, selected.task_id().get());
            assert_eq!(
                narrowing.statement,
                StatementExecutionBinding::read_private(&path).unwrap()
            );
            assert!(
                fixture
                    .controls
                    .claim(kind, fixture.execution, fixture.process, true)
                    .unwrap()
                    .is_none(),
                "an execution-only probe cannot bypass Task narrowing"
            );
            for foreign in [
                root_on_same_backend,
                task(&fixture, 3),
                TaskIdentity::new(
                    fixture.execution,
                    novarocks_execution_types::StageId::new(2).unwrap(),
                    selected.task_id(),
                    fixture.process,
                ),
                TaskIdentity::new(
                    QueryExecutionId::new(fixture.execution.query_id(), AttemptId::new(2).unwrap())
                        .unwrap(),
                    selected.stage_id(),
                    selected.task_id(),
                    fixture.process,
                ),
                TaskIdentity::new(
                    fixture.execution,
                    selected.stage_id(),
                    selected.task_id(),
                    novarocks_cluster_types::testkit::worker_process_id(),
                ),
            ] {
                assert!(
                    fixture
                        .controls
                        .claim_task(kind, foreign, true)
                        .unwrap()
                        .is_none()
                );
            }
            assert!(fixture.role.scope().observations().is_empty());
        }
        for kind in kinds {
            let persistent = kind == QueryLifecycleFaultKind::CreateTaskBeforeWorkerHold;
            let claim = fixture
                .controls
                .claim_task(kind, selected, persistent)
                .unwrap()
                .unwrap();
            claim.record_hit().unwrap();
            assert!(
                fixture
                    .controls
                    .claim_task(kind, root_on_same_backend, true)
                    .unwrap()
                    .is_none(),
                "a cached persistent claim remains exact to the selected Task"
            );
            assert_eq!(
                fixture
                    .controls
                    .claim_task(kind, selected, persistent)
                    .unwrap()
                    .is_some(),
                persistent
            );
            let binding = StatementExecutionBinding::read_private(&fault_binding_path(
                fixture.directory.path(),
                kind,
                0,
                &fixture.token,
            ))
            .unwrap();
            end_fixture(&fixture, kind, &binding);
            assert!(
                fixture
                    .controls
                    .claim_task(kind, selected, true)
                    .unwrap()
                    .is_none()
            );
        }
        assert_eq!(
            fixture
                .role
                .scope()
                .observations()
                .iter()
                .filter(|e| e.event == "hit")
                .count(),
            2
        );
        assert_eq!(
            controls
                .publish_nominated_writer_task(&nomination, selected, destination)
                .unwrap(),
            0
        );
        let mut foreign = nomination.clone();
        foreign.statement_generation += 1;
        assert!(
            controls
                .publish_nominated_writer_task(&foreign, selected, destination)
                .is_err()
        );
        role.close_and_join().unwrap();
        runner.end_and_join().unwrap();
    }

    #[test]
    fn nomination_uses_authenticated_receipt_and_own_label_and_never_redirects_a_spent_grant() {
        let fixture = controlled("create-task-ack-drop");
        let parameters = serde_json::json!({"action":"bind-create-task-ack-drop","root":fixture.directory.path(),"backend_index":23,"statement_run_token":fixture.token,"target_session_id":"rpc-tests","target_process_receipt":fixture.runner.process_receipt_path()});
        let declaration = SessionDeclaration {
            schema_version: 1,
            session_id: "coordinator-bind".into(),
            launch_id: fixture.coordinator.to_string(),
            role: SessionRole::Coordinator,
            lifetime_millis: 10_000,
            liveness_socket: fixture.directory.path().join("coordinator.sock"),
            handshake_secret: "01234567890123456789012345678901".into(),
            domain_grants: vec![
                DomainGrant {
                    domain: "native".into(),
                    grant_id: "bind".into(),
                    parameters: parameters.clone(),
                },
                DomainGrant {
                    domain: "wrong-domain".into(),
                    grant_id: "not-rpc".into(),
                    parameters,
                },
            ],
        };
        let path = fixture.directory.path().join("coordinator.json");
        declaration.write_private(&path).unwrap();
        let mut runner = RunnerSession::start(declaration).unwrap();
        let mut role = PreparedRoleSession::read_and_claim(&path, SessionRole::Coordinator)
            .unwrap()
            .bind(ProcessBinding::Coordinator(fixture.coordinator))
            .unwrap();
        assert!(RpcTestControls::from_grants(role.scope().grants_for("wrong-domain")).is_err());
        let controls = RpcBindings::from_grants(role.scope().grants_for("native")).unwrap();
        let nomination = StatementWorkNomination {
            target_session_id: "coordinator-bind".into(),
            statement_run_token: fixture.token.clone(),
            coordinator_process_id: fixture.coordinator.to_string(),
            session_key: 1,
            statement_generation: 1,
        };
        let input = statement_input(&nomination, role.scope().launch_id(), "SELECT 1");
        controls.pin_statement_input(&input).unwrap();
        controls.nominate_statement(&input, &nomination).unwrap();
        let other = StatementWorkNomination {
            statement_run_token: "other-statement".into(),
            ..nomination.clone()
        };
        assert_eq!(
            controls
                .publish_nominated_binding(&other, fixture.process, fixture.execution)
                .unwrap(),
            0
        );
        assert_eq!(
            controls
                .publish_nominated_binding(
                    &nomination,
                    novarocks_cluster_types::testkit::worker_process_id(),
                    fixture.execution
                )
                .unwrap(),
            0
        );
        assert!(role.scope().observations().is_empty());
        assert_eq!(
            controls
                .publish_nominated_binding(&nomination, fixture.process, fixture.execution)
                .unwrap(),
            1
        );
        let target = fault_binding_path(
            fixture.directory.path(),
            QueryLifecycleFaultKind::CreateTaskAckDrop,
            23,
            &fixture.token,
        );
        let original = StatementExecutionBinding::read_private(&target).unwrap();
        assert_eq!(original.backend_index, 23);
        assert_eq!(original.process().unwrap(), fixture.process);
        let replan =
            QueryExecutionId::new(fixture.execution.query_id(), AttemptId::new(2).unwrap())
                .unwrap();
        assert_eq!(
            controls
                .publish_nominated_binding(&nomination, fixture.process, replan)
                .unwrap(),
            0
        );
        assert_eq!(
            StatementExecutionBinding::read_private(&target)
                .unwrap()
                .execution()
                .unwrap(),
            fixture.execution
        );
        assert_eq!(
            role.scope()
                .observations()
                .iter()
                .filter(|observation| observation.event == "hit")
                .count(),
            1
        );
        runner.end_and_join().unwrap();
        role.close_and_join().unwrap();
    }
    #[test]
    fn first_nomination_pin_survives_no_publication_and_rejects_rearmed_generation() {
        let directory = tempfile::Builder::new()
            .prefix("g2-first-pin-")
            .tempdir_in("/tmp")
            .unwrap();
        let coordinator = novarocks_cluster_types::testkit::coordinator_process_id();
        let token = "first-selection";
        let declaration=SessionDeclaration{schema_version:1,session_id:"first-fe".into(),launch_id:coordinator.to_string(),role:SessionRole::Coordinator,lifetime_millis:10_000,liveness_socket:directory.path().join("fe.sock"),handshake_secret:"01234567890123456789012345678901".into(),domain_grants:["bind-create-task-ack-drop","bind-task-status-subscription-drop"].into_iter().enumerate().map(|(index,action)|DomainGrant{domain:"native".into(),grant_id:format!("bind-{index}"),parameters:serde_json::json!({"action":action,"root":directory.path(),"backend_index":23,"statement_run_token":token,"target_session_id":"future-be","target_process_receipt":directory.path().join("not-started.process.json")})}).collect()};
        let path = directory.path().join("fe.json");
        declaration.write_private(&path).unwrap();
        let mut runner = RunnerSession::start(declaration).unwrap();
        let mut role = PreparedRoleSession::read_and_claim(&path, SessionRole::Coordinator)
            .unwrap()
            .bind(ProcessBinding::Coordinator(coordinator))
            .unwrap();
        let controls = RpcBindings::from_grants(role.scope().grants_for("native")).unwrap();
        let a = StatementWorkNomination {
            target_session_id: "first-fe".into(),
            statement_run_token: token.into(),
            coordinator_process_id: coordinator.to_string(),
            session_key: 2,
            statement_generation: 3,
        };
        let backend = novarocks_cluster_types::testkit::worker_process_id();
        let execution =
            QueryExecutionId::new(QueryId::new(91, 93), AttemptId::new(1).unwrap()).unwrap();
        assert!(
            controls
                .publish_nominated_binding(&a, backend, execution)
                .unwrap_err()
                .contains("not nominated")
        );
        // The receipt does not exist. Pure first selection must neither read
        // it nor consume permission; A is pinned before any work/publication.
        let input = statement_input(&a, role.scope().launch_id(), "SELECT 1");
        controls.pin_statement_input(&input).unwrap();
        controls.nominate_statement(&input, &a).unwrap();
        let input = statement_input(&a, role.scope().launch_id(), "SELECT 1");
        controls.pin_statement_input(&input).unwrap();
        controls.nominate_statement(&input, &a).unwrap();
        assert!(role.scope().observations().is_empty());
        let mut b = a.clone();
        b.statement_generation += 1;
        for _ in 0..2 {
            assert!(
                controls
                    .nominate_statement(
                        &statement_input(&b, role.scope().launch_id(), "SELECT 1"),
                        &b
                    )
                    .is_err()
            );
            assert!(
                controls
                    .publish_nominated_binding(&b, backend, execution)
                    .unwrap_err()
                    .contains("frozen")
            );
        }
        for field in 0..3 {
            let mut changed = a.clone();
            match field {
                0 => changed.session_key += 1,
                1 => {
                    changed.coordinator_process_id =
                        novarocks_cluster_types::testkit::coordinator_process_id().to_string()
                }
                _ => changed.target_session_id = "another-fe-session".into(),
            }
            assert!(
                controls
                    .nominate_statement(
                        &statement_input(&changed, role.scope().launch_id(), "SELECT 1"),
                        &changed
                    )
                    .is_err()
            );
            assert!(
                controls
                    .publish_nominated_binding(&changed, backend, execution)
                    .is_err()
            );
        }
        let input = statement_input(&a, role.scope().launch_id(), "SELECT 1");
        controls.pin_statement_input(&input).unwrap();
        controls.nominate_statement(&input, &a).unwrap();
        assert!(
            role.scope().observations().is_empty(),
            "pinning and refused rearm are not control actions"
        );
        assert!(
            !fault_binding_path(
                directory.path(),
                QueryLifecycleFaultKind::CreateTaskAckDrop,
                23,
                token
            )
            .exists()
        );
        runner.end_and_join().unwrap();
        role.close_and_join().unwrap();
    }
    #[test]
    fn missing_target_receipt_fails_before_a_binding_permission_is_consumed() {
        let fixture = controlled("create-task-ack-drop");
        let declaration = SessionDeclaration {
            schema_version: 1,
            session_id: "missing-receipt-fe".into(),
            launch_id: fixture.coordinator.to_string(),
            role: SessionRole::Coordinator,
            lifetime_millis: 10_000,
            liveness_socket: fixture.directory.path().join("missing-fe.sock"),
            handshake_secret: "01234567890123456789012345678901".into(),
            domain_grants: vec![DomainGrant {
                domain: "native".into(),
                grant_id: "must-read-exact".into(),
                parameters: serde_json::json!({"action":"bind-create-task-ack-drop","root":fixture.directory.path(),"backend_index":41,"statement_run_token":fixture.token,"target_session_id":"rpc-tests","target_process_receipt":fixture.directory.path().join("missing-receipt.json")}),
            }],
        };
        let path = fixture.directory.path().join("missing-fe.json");
        declaration.write_private(&path).unwrap();
        let mut runner = RunnerSession::start(declaration).unwrap();
        let mut role = PreparedRoleSession::read_and_claim(&path, SessionRole::Coordinator)
            .unwrap()
            .bind(ProcessBinding::Coordinator(fixture.coordinator))
            .unwrap();
        let controls = RpcBindings::from_grants(role.scope().grants_for("native")).unwrap();
        let nomination = StatementWorkNomination {
            target_session_id: "missing-receipt-fe".into(),
            statement_run_token: fixture.token.clone(),
            coordinator_process_id: fixture.coordinator.to_string(),
            session_key: 1,
            statement_generation: 1,
        };
        let input = statement_input(&nomination, role.scope().launch_id(), "SELECT 1");
        controls.pin_statement_input(&input).unwrap();
        controls.nominate_statement(&input, &nomination).unwrap();
        assert!(
            controls
                .publish_nominated_binding(&nomination, fixture.process, fixture.execution)
                .is_err()
        );
        assert!(role.scope().observations().is_empty());
        assert!(
            !fault_binding_path(
                fixture.directory.path(),
                QueryLifecycleFaultKind::CreateTaskAckDrop,
                41,
                &fixture.token
            )
            .exists()
        );
        runner.end_and_join().unwrap();
        role.close_and_join().unwrap();
    }
    #[test]
    fn rpc_controls_cannot_combine_two_actual_worker_launches() {
        let first = controlled("create-task-ack-drop");
        let second = controlled("create-task-ack-drop");
        let mut grants = first.role.scope().grants_for("native");
        grants.extend(second.role.scope().grants_for("native"));
        assert!(RpcTestControls::from_grants(grants).is_err());
        assert!(first.role.scope().observations().is_empty());
        assert!(second.role.scope().observations().is_empty());
    }
    #[test]
    fn preparation_target_cannot_redirect_to_another_task_or_process() {
        let fixture = controlled("preparation-hold");
        assert!(
            fixture
                .controls
                .claim_preparation_hold(task(&fixture, 3))
                .unwrap()
                .is_none()
        );
        let exact = task(&fixture, 2);
        let other = TaskIdentity::new(
            fixture.execution,
            exact.stage_id(),
            exact.task_id(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        assert!(
            fixture
                .controls
                .claim_preparation_hold(other)
                .unwrap()
                .is_none()
        );
        assert!(fixture.role.scope().observations().is_empty());
        assert!(
            fixture
                .controls
                .claim_preparation_hold(exact)
                .unwrap()
                .is_some()
        );
    }
    #[test]
    fn after_visible_prefix_action_is_dormant_until_its_exact_activation_and_end_is_final() {
        let kind = QueryLifecycleFaultKind::TaskExecutionFailureAfterVisiblePrefix;
        let fixture = controlled(kind.as_str());
        let binding = bind_fixture(&fixture, kind);
        assert!(
            fixture
                .controls
                .claim(kind, fixture.execution, fixture.process, false)
                .unwrap()
                .is_none()
        );
        binding
            .write_private(
                &fault_binding_path(
                    fixture.directory.path(),
                    kind,
                    0,
                    &binding.statement_run_token,
                )
                .with_extension("enable.json"),
            )
            .unwrap();
        assert!(
            fixture
                .controls
                .claim(kind, fixture.execution, fixture.process, true)
                .unwrap()
                .is_some()
        );
        end_fixture(&fixture, kind, &binding);
        assert!(
            fixture
                .controls
                .claim(kind, fixture.execution, fixture.process, true)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn visible_prefix_dormant_reservation_uses_one_real_grant_without_activating_or_recording_hit()
    {
        let kind = QueryLifecycleFaultKind::TaskExecutionFailureAfterVisiblePrefix;
        let fixture = controlled(kind.as_str());
        assert!(
            fixture
                .controls
                .claim_dormant_after_visible_prefix(fixture.execution, fixture.process)
                .unwrap()
                .is_none()
        );
        let binding = bind_fixture(&fixture, kind);
        let foreign_execution =
            QueryExecutionId::new(QueryId::new(71, 73), AttemptId::new(2).unwrap()).unwrap();
        assert!(
            fixture
                .controls
                .claim_dormant_after_visible_prefix(foreign_execution, fixture.process)
                .unwrap()
                .is_none()
        );
        assert!(
            fixture
                .controls
                .claim_dormant_after_visible_prefix(
                    fixture.execution,
                    novarocks_cluster_types::testkit::worker_process_id()
                )
                .unwrap()
                .is_none()
        );
        let claim = fixture
            .controls
            .claim_dormant_after_visible_prefix(fixture.execution, fixture.process)
            .unwrap()
            .unwrap();
        let same = fixture
            .controls
            .claim_dormant_after_visible_prefix(fixture.execution, fixture.process)
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&claim.inner, &same.inner));
        assert!(
            !fixture
                .controls
                .after_visible_prefix_enabled(&claim)
                .unwrap()
        );
        for persistent in [false, true] {
            assert!(
                fixture
                    .controls
                    .claim(kind, fixture.execution, fixture.process, persistent)
                    .unwrap()
                    .is_none()
            );
        }
        let path = fault_binding_path(fixture.directory.path(), kind, 0, &fixture.token);
        assert!(!path.with_extension("hit.json").exists());
        assert!(
            !fixture
                .role
                .scope()
                .observations()
                .iter()
                .any(|event| event.event == "hit")
        );
        binding
            .write_private(&path.with_extension("enable.json"))
            .unwrap();
        assert!(
            fixture
                .controls
                .after_visible_prefix_enabled(&claim)
                .unwrap()
        );
        let enabled = fixture
            .controls
            .claim(kind, fixture.execution, fixture.process, true)
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&claim.inner, &enabled.inner));
        assert!(
            fixture
                .controls
                .claim(kind, fixture.execution, fixture.process, false)
                .unwrap()
                .is_none()
        );
        // Activation is still not an action hit or a Task acceptance receipt.
        assert!(!path.with_extension("hit.json").exists());
        claim.record_hit().unwrap();
        let bytes = std::fs::read(path.with_extension("hit.json")).unwrap();
        enabled.record_hit().unwrap();
        assert_eq!(
            std::fs::read(path.with_extension("hit.json")).unwrap(),
            bytes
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
    }

    #[test]
    fn visible_prefix_dormant_activation_rejects_foreign_binding_and_foreign_claim_owner() {
        let kind = QueryLifecycleFaultKind::TaskExecutionFailureAfterVisiblePrefix;
        let fixture = controlled(kind.as_str());
        let mut binding = bind_fixture(&fixture, kind);
        let claim = fixture
            .controls
            .claim_dormant_after_visible_prefix(fixture.execution, fixture.process)
            .unwrap()
            .unwrap();
        let other = controlled(kind.as_str());
        assert!(other.controls.after_visible_prefix_enabled(&claim).is_err());
        binding.attempt_id += 1;
        let path = fault_binding_path(fixture.directory.path(), kind, 0, &fixture.token);
        binding
            .write_private(&path.with_extension("enable.json"))
            .unwrap();
        assert!(
            fixture
                .controls
                .after_visible_prefix_enabled(&claim)
                .is_err()
        );
        assert!(
            fixture
                .controls
                .claim(kind, fixture.execution, fixture.process, true)
                .is_err()
        );
        assert!(!path.with_extension("hit.json").exists());
        assert!(
            !fixture
                .role
                .scope()
                .observations()
                .iter()
                .any(|event| event.event == "hit")
        );
    }

    #[test]
    fn visible_prefix_dormant_action_end_is_sticky_even_if_the_enable_and_end_files_change() {
        let kind = QueryLifecycleFaultKind::TaskExecutionFailureAfterVisiblePrefix;
        let fixture = controlled(kind.as_str());
        let binding = bind_fixture(&fixture, kind);
        let claim = fixture
            .controls
            .claim_dormant_after_visible_prefix(fixture.execution, fixture.process)
            .unwrap()
            .unwrap();
        let ended = end_fixture(&fixture, kind, &binding);
        assert!(
            !fixture
                .controls
                .after_visible_prefix_enabled(&claim)
                .unwrap()
        );
        std::fs::remove_file(ended).unwrap();
        let path = fault_binding_path(fixture.directory.path(), kind, 0, &fixture.token);
        binding
            .write_private(&path.with_extension("enable.json"))
            .unwrap();
        assert!(
            !fixture
                .controls
                .after_visible_prefix_enabled(&claim)
                .unwrap()
        );
        assert!(
            fixture
                .controls
                .claim_dormant_after_visible_prefix(fixture.execution, fixture.process)
                .unwrap()
                .is_none()
        );
        assert!(
            fixture
                .controls
                .claim(kind, fixture.execution, fixture.process, true)
                .unwrap()
                .is_none()
        );
        assert!(!path.with_extension("hit.json").exists());
    }

    #[test]
    fn visible_prefix_dormant_role_close_disables_the_original_reservation_without_hit() {
        let kind = QueryLifecycleFaultKind::TaskExecutionFailureAfterVisiblePrefix;
        let mut fixture = controlled(kind.as_str());
        let binding = bind_fixture(&fixture, kind);
        let claim = fixture
            .controls
            .claim_dormant_after_visible_prefix(fixture.execution, fixture.process)
            .unwrap()
            .unwrap();
        fixture.runner.end_and_join().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(1);
        while fixture.role.scope().is_active() && std::time::Instant::now() < deadline {
            std::thread::yield_now();
        }
        assert!(!fixture.role.scope().is_active());
        assert!(
            !fixture
                .controls
                .after_visible_prefix_enabled(&claim)
                .unwrap()
        );
        assert!(
            fixture
                .controls
                .claim_dormant_after_visible_prefix(fixture.execution, fixture.process)
                .unwrap()
                .is_none()
        );
        let path = fault_binding_path(
            fixture.directory.path(),
            kind,
            0,
            &binding.statement_run_token,
        );
        assert!(!path.with_extension("hit.json").exists());
    }

    #[test]
    fn receive_progress_requires_a_live_single_use_grant_on_the_selected_worker() {
        let mut fixture = controlled("ingress-receive");
        let claim = |token| fixture.controls.claim_ingress_receive(token).unwrap();
        assert!(claim("another-stream").is_none());
        let (mut held, execution) = claim(&fixture.token).unwrap();
        assert_eq!(execution, fixture.execution);
        assert_eq!(held.process_id, fixture.process);
        held.record_hit().unwrap();
        assert!(claim(&fixture.token).is_none());
        fixture.runner.end_and_join().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(1);
        while held.cancellation().is_active() && std::time::Instant::now() < deadline {
            std::thread::yield_now();
        }
        assert!(!held.cancellation().is_active());
    }

    #[test]
    fn role_end_disables_unclaimed_backend_action() {
        let mut fixture = controlled("ingress-hold");
        fixture.runner.end_and_join().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(1);
        while fixture.role.scope().is_active() && std::time::Instant::now() < deadline {
            std::thread::yield_now();
        }
        assert!(
            fixture
                .controls
                .claim_node_execution_hold("ingress-hold", node_execution(&fixture), None)
                .unwrap()
                .is_none()
        );
    }
    #[test]
    fn restart_placement_is_bound_to_the_first_attempt_and_closes_with_its_session() {
        let directory = tempfile::tempdir().unwrap();
        let coordinator = novarocks_cluster_types::testkit::coordinator_process_id();
        let backend = novarocks_cluster_types::testkit::worker_process_id();
        let receipt = directory.path().join("selected.process.json");
        RoleProcessReceipt {
            schema_version: 1,
            session_id: "selected-be".into(),
            launch_id: "be-launch".into(),
            role: SessionRole::Worker,
            process_id: backend.to_string(),
        }
        .write_private(&receipt)
        .unwrap();
        let declaration = SessionDeclaration {
            schema_version: 1,
            session_id: "placement-fe".into(),
            launch_id: coordinator.to_string(),
            role: SessionRole::Coordinator,
            lifetime_millis: 10_000,
            liveness_socket: directory.path().join("placement.sock"),
            handshake_secret: "01234567890123456789012345678901".into(),
            domain_grants: vec![DomainGrant {
                domain: "native".into(),
                grant_id: "restart-placement".into(),
                parameters: serde_json::json!({"action":"bind-restart-after-node-execution-creation-header", "root":directory.path(), "backend_index":23, "statement_run_token":"selected-work", "target_session_id":"selected-be", "target_process_receipt":receipt}),
            }],
        };
        let path = directory.path().join("placement.json");
        declaration.write_private(&path).unwrap();
        let mut runner = RunnerSession::start(declaration).unwrap();
        let mut role = PreparedRoleSession::read_and_claim(&path, SessionRole::Coordinator)
            .unwrap()
            .bind(ProcessBinding::Coordinator(coordinator))
            .unwrap();
        let controls = RpcBindings::from_grants(role.scope().grants_for("native")).unwrap();
        let nomination = StatementWorkNomination {
            target_session_id: "placement-fe".into(),
            statement_run_token: "selected-work".into(),
            coordinator_process_id: coordinator.to_string(),
            session_key: 2,
            statement_generation: 3,
        };
        let first =
            QueryExecutionId::new(QueryId::new(91, 93), AttemptId::new(1).unwrap()).unwrap();
        let successor =
            QueryExecutionId::new(first.query_id(), AttemptId::new(2).unwrap()).unwrap();
        assert!(
            controls
                .preferred_worker_process(&nomination, first)
                .is_err()
        );
        let input = statement_input(&nomination, role.scope().launch_id(), "SELECT 1");
        controls.pin_statement_input(&input).unwrap();
        controls.nominate_statement(&input, &nomination).unwrap();
        assert_eq!(
            controls
                .preferred_worker_process(&nomination, first)
                .unwrap(),
            Some(backend)
        );
        assert!(
            role.scope().observations().is_empty(),
            "selection alone does not claim or hit a binding permission"
        );
        controls
            .publish_nominated_binding(&nomination, backend, first)
            .unwrap();
        let publication_observations = role.scope().observations();
        assert_eq!(
            publication_observations
                .iter()
                .filter(|event| event.event == "hit")
                .count(),
            1,
            "publishing the exact binding reaches the FE binding action"
        );
        assert_eq!(
            controls
                .preferred_worker_process(&nomination, first)
                .unwrap(),
            Some(backend)
        );
        assert_eq!(
            controls
                .preferred_worker_process(&nomination, successor)
                .unwrap(),
            None,
            "spent restart permission cannot constrain a successor to the old process"
        );
        assert_eq!(
            role.scope().observations().len(),
            publication_observations.len(),
            "repeated placement selection does not consume another permission"
        );
        runner.end_and_join().unwrap();
        role.close_and_join().unwrap();
        assert_eq!(
            controls
                .preferred_worker_process(&nomination, first)
                .unwrap(),
            None
        );
    }
    #[test]
    fn unbound_input_pin_refuses_client_sql_rearm_but_allows_a_fresh_declared_slot() {
        let directory = tempfile::tempdir().unwrap();
        let coordinator = novarocks_cluster_types::testkit::coordinator_process_id();
        let declaration = SessionDeclaration {
            schema_version: 1,
            session_id: "input-pin-fe".into(),
            launch_id: coordinator.to_string(),
            role: SessionRole::Coordinator,
            lifetime_millis: 10_000,
            liveness_socket: directory.path().join("input.sock"),
            handshake_secret: "01234567890123456789012345678901".into(),
            domain_grants: [
                ("bind-create-task-ack-drop", "original-input"),
                ("bind-task-status-subscription-drop", "original-input"),
                ("bind-restart-after-node-execution-creation-header", "fresh-input"),
            ].into_iter().enumerate().map(|(index, (action, token))| DomainGrant {
                domain: "native".into(),
                grant_id: format!("input-{index}"),
                parameters: serde_json::json!({"action":action,"root":directory.path(),
                    "backend_index":index,"statement_run_token":token,"target_session_id":"future-be",
                    "target_process_receipt":directory.path().join("not-started.process.json")}),
            }).collect(),
        };
        let path = directory.path().join("input-fe.json");
        declaration.write_private(&path).unwrap();
        let mut runner = RunnerSession::start(declaration).unwrap();
        let mut role = PreparedRoleSession::read_and_claim(&path, SessionRole::Coordinator)
            .unwrap()
            .bind(ProcessBinding::Coordinator(coordinator))
            .unwrap();
        let controls = RpcBindings::from_grants(role.scope().grants_for("native")).unwrap();
        let nomination = StatementWorkNomination {
            target_session_id: role.scope().session_id().into(),
            statement_run_token: "original-input".into(),
            coordinator_process_id: coordinator.to_string(),
            session_key: 1,
            statement_generation: 1,
        };
        let input = statement_input(&nomination, role.scope().launch_id(), "SELECT 1");
        assert!(
            controls
                .nominate_statement(&input, &nomination)
                .unwrap_err()
                .contains("not pinned")
        );
        let unknown = StatementInputNomination {
            statement_run_token: "unlisted-input".into(),
            ..input.clone()
        };
        controls.pin_statement_input(&unknown).unwrap();
        assert!(controls.nominations().iter().all(|pin| pin.input.is_none()));
        controls.pin_statement_input(&input).unwrap();
        controls.pin_statement_input(&input).unwrap();
        // No actual statement or target receipt has been bound. Draining an
        // observer cannot erase these independent finite input pins.
        assert!(
            controls
                .nominations()
                .iter()
                .all(|pin| pin.statement.is_none())
        );
        let replacement = StatementWorkNomination {
            session_key: 2,
            ..nomination.clone()
        };
        let replacement_input = statement_input(&replacement, role.scope().launch_id(), "SELECT 1");
        let different_sql = statement_input(&nomination, role.scope().launch_id(), "SELECT 2");
        for changed in [
            replacement_input.clone(),
            different_sql.clone(),
            StatementInputNomination {
                target_launch_id: "another-launch".into(),
                ..input.clone()
            },
            StatementInputNomination {
                target_session_id: "another-session".into(),
                ..input.clone()
            },
            StatementInputNomination {
                coordinator_process_id: novarocks_cluster_types::testkit::coordinator_process_id()
                    .to_string(),
                ..input.clone()
            },
        ] {
            assert!(controls.pin_statement_input(&changed).is_err());
        }
        assert!(
            controls
                .nominate_statement(&replacement_input, &replacement)
                .is_err()
        );
        assert!(
            controls
                .nominate_statement(&different_sql, &nomination)
                .is_err()
        );
        assert!(controls.nominate_statement(&input, &replacement).is_err());
        let fresh = StatementWorkNomination {
            statement_run_token: "fresh-input".into(),
            ..replacement.clone()
        };
        let fresh_input = statement_input(&fresh, role.scope().launch_id(), "SELECT 2");
        controls.pin_statement_input(&fresh_input).unwrap();
        controls.nominate_statement(&fresh_input, &fresh).unwrap();
        assert!(controls.nominations()[0].statement.is_none());
        assert!(controls.nominations()[1].statement.is_none());
        assert!(role.scope().observations().is_empty());
        assert!(!controls.has_publications());
        assert!(
            role.scope()
                .grants_for("native")
                .iter()
                .all(|grant| grant.cancellation().is_active())
        );
        assert!(!directory.path().join("not-started.process.json").exists());
        runner.end_and_join().unwrap();
        role.close_and_join().unwrap();
        assert!(
            controls
                .pin_statement_input(&input)
                .unwrap_err()
                .contains("closed")
        );
        assert!(
            controls
                .nominate_statement(&input, &nomination)
                .unwrap_err()
                .contains("closed")
        );
    }
}
