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

//! Statement-scoped control RPC actions. Only a nominated attempt can consume
//! the original coordinator grant. Socket selection stays in the FE cache.
use novarocks_cluster_types::WorkerProcessId;
use novarocks_dev_controls::scope::{GrantHandle, ProcessBinding};
use novarocks_dev_controls::target_binding::StatementWorkNomination;
use novarocks_execution_types::{QueryExecutionId, TaskIdentity, TaskOperationId};
use novarocks_observation_markers as markers;
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, OnceLock},
    time::Duration,
};

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "kebab-case")]
enum Action {
    RefuseCreate,
    AttemptPanic,
    HoldDial,
    SubscriptionLiveness,
    Observe,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Target {
    token: String,
    action: Action,
    barrier: Option<PathBuf>,
}
struct Grant {
    probe: Option<novarocks_dev_controls::scope::ActionClaim>,
    permission: GrantHandle,
    target: Target,
    execution: OnceLock<QueryExecutionId>,
    /// The worker whose short dial was held, decided by the first such dial.
    held: OnceLock<Option<WorkerProcessId>>,
}
pub struct ControlRpc(BTreeMap<String, Grant>);
fn execution_id(execution: QueryExecutionId) -> String {
    format!(
        "{}:{}:{}",
        execution.query_id().high(),
        execution.query_id().low(),
        execution.attempt_id().get()
    )
}
impl ControlRpc {
    pub const DOMAIN: &'static str = "control-rpc";
    pub fn from_grants(grants: Vec<GrantHandle>) -> Result<Option<Arc<Self>>, String> {
        if grants.is_empty() {
            return Ok(None);
        }
        let mut actions = BTreeMap::new();
        for permission in grants {
            let scope = permission.cancellation();
            let target: Target = serde_json::from_value(permission.parameters().clone())
                .map_err(|_| "Invalid control RPC parameters")?;
            if permission.domain() != Self::DOMAIN
                || !scope.is_active()
                || !matches!(scope.process(), ProcessBinding::Coordinator(_))
                || target.token.is_empty()
                || (target.action == Action::HoldDial) != target.barrier.is_some()
                || target
                    .barrier
                    .as_ref()
                    .is_some_and(|path| !path.is_absolute())
            {
                return Err("Invalid control RPC authorization".into());
            }
            let probe = if target.action == Action::SubscriptionLiveness {
                let mut claim = permission
                    .claim_once(scope.process())
                    .map_err(|e| e.to_string())?;
                claim.record_hit().map_err(|e| e.to_string())?;
                Some(claim)
            } else {
                None
            };
            if actions
                .insert(
                    target.token.clone(),
                    Grant {
                        probe,
                        permission,
                        target,
                        execution: OnceLock::new(),
                        held: OnceLock::new(),
                    },
                )
                .is_some()
            {
                return Err("Duplicate control RPC statement".into());
            }
        }
        Ok(Some(Arc::new(Self(actions))))
    }
    pub fn subscription_scope(&self) -> Option<novarocks_dev_controls::scope::ControlCancellation> {
        self.0
            .values()
            .find_map(|grant| grant.probe.as_ref().map(|probe| probe.cancellation()))
    }
    /// Make the nominated statement dial its short reads again. Setup
    /// statements can leave warm connections behind.
    pub fn retire_short_reads<'a>(
        &self,
        execution: QueryExecutionId,
        clients: impl IntoIterator<Item = &'a crate::transport::Client>,
    ) -> Result<(), String> {
        if self
            .grant(execution)
            .is_some_and(|grant| grant.target.action == Action::HoldDial)
        {
            for client in clients {
                client.retire_short_probe_channel()?;
            }
        }
        Ok(())
    }
    pub fn bind(&self, execution: QueryExecutionId, nomination: &StatementWorkNomination) {
        let Some(grant) = self.0.get(&nomination.statement_run_token) else {
            return;
        };
        let scope = grant.permission.cancellation();
        if scope.is_active()
            && scope.session_id() == nomination.target_session_id
            && nomination
                .coordinator_process()
                .is_ok_and(|process| scope.process() == ProcessBinding::Coordinator(process))
        {
            let _ = grant.execution.set(execution);
        }
    }
    fn grant(&self, execution: QueryExecutionId) -> Option<&Grant> {
        self.0.values().find(|grant| {
            grant.execution.get() == Some(&execution) && grant.permission.cancellation().is_active()
        })
    }
    pub fn observe_exchange_open(
        &self,
        receipt: &novarocks_execution_types::UpdateTaskReceipt,
        operation: TaskOperationId,
    ) {
        use novarocks_execution_types::TaskDomainReceipt;
        let task = receipt.identity();
        let execution = task.query_execution_id();
        if self
            .grant(execution)
            .is_some_and(|grant| grant.target.action == Action::SubscriptionLiveness)
            && matches!(receipt.receipt(),TaskDomainReceipt::OpenExchangeEdges{opened} if !opened.is_empty())
        {
            eprintln!(
                "{} execution_id={} backend={} operation_id={operation}",
                markers::TASK_EXCHANGE_OPEN_ACK,
                execution_id(execution),
                task.worker_process_id()
            );
        }
    }
    pub fn panic_after_acceptance(
        &self,
        observation: &novarocks_attempt::input::OperationObservation,
    ) {
        use novarocks_attempt::input::AckPayload;
        use novarocks_execution_types::{OperationKind, OperationOutcome};
        let reply = &observation.reply;
        let AckPayload::Create(receipt) = reply.payload() else {
            return;
        };
        if observation.reply_contract_violation
            || reply.kind() != OperationKind::CreateTask
            || reply.worker_outcome() != Some(OperationOutcome::Accepted)
            || receipt.current_status().is_terminal()
        {
            return;
        }
        let task = receipt.identity();
        let execution = task.query_execution_id();
        let Some(grant) = self
            .grant(execution)
            .filter(|g| g.target.action == Action::AttemptPanic)
        else {
            return;
        };
        let scope = grant.permission.cancellation();
        let ProcessBinding::Coordinator(coordinator) = scope.process() else {
            return;
        };
        let Ok(mut claim) = grant.permission.claim_once(scope.process()) else {
            return;
        };
        if claim.record_hit().is_err() {
            return;
        }
        eprintln!(
            "{} token={} execution_id={} coordinator={coordinator} backend={} operation={} stage={} task={}",
            markers::CONTROL_RPC_ATTEMPT_PANIC,
            grant.target.token.escape_default(),
            execution_id(execution),
            task.worker_process_id(),
            reply.operation_id(),
            task.stage_id().get(),
            task.task_id().get(),
        );
        panic!("injected attempt failure after Worker acceptance");
    }

    pub fn close_create_gate(&self, identity: TaskIdentity, operation: TaskOperationId) -> bool {
        let execution = identity.query_execution_id();
        let Some(grant) = self
            .grant(execution)
            .filter(|grant| grant.target.action == Action::RefuseCreate)
        else {
            return false;
        };
        let scope = grant.permission.cancellation();
        let Ok(mut claim) = grant.permission.claim_once(scope.process()) else {
            return false;
        };
        if claim.record_hit().is_err() {
            return false;
        }
        eprintln!(
            "{} token={} execution_id={} backend={} operation={operation} stage={} task={}",
            markers::CONTROL_RPC_CREATE_REFUSAL,
            grant.target.token.escape_default(),
            execution_id(execution),
            identity.worker_process_id(),
            identity.stage_id().get(),
            identity.task_id().get(),
        );
        true
    }
    /// Hold the first short dial of the statement. Its other dials go on once
    /// that hold has been announced, so they are observed to pass a held one.
    pub async fn before_dial(&self, execution: QueryExecutionId, backend: WorkerProcessId) {
        let Some(grant) = self.grant(execution) else {
            return;
        };
        let announce = |marker: &str| {
            eprintln!(
                "{marker} token={} execution_id={} backend={backend}",
                grant.target.token.escape_default(),
                execution_id(execution)
            );
        };
        let Some(barrier) = &grant.target.barrier else {
            announce(markers::CONTROL_RPC_SHORT_DIAL);
            return;
        };
        let scope = grant.permission.cancellation();
        let mut first = false;
        let held = *grant.held.get_or_init(|| {
            first = true;
            announce(markers::CONTROL_RPC_SHORT_DIAL);
            let mut claim = grant.permission.claim_once(scope.process()).ok()?;
            claim.record_hit().ok()?;
            announce(markers::CONTROL_RPC_DIAL_HELD);
            Some(backend)
        });
        if !first {
            announce(markers::CONTROL_RPC_SHORT_DIAL);
        }
        if held != Some(backend) {
            return;
        }
        while scope.is_active() {
            if std::fs::read_to_string(barrier).is_ok_and(|text| text == grant.target.token) {
                let _ = std::fs::write(barrier.with_extension("resumed"), &grant.target.token);
                return;
            }
            tokio::select! {
                _=scope.cancelled()=>return,
                _=tokio::time::sleep(Duration::from_millis(10))=>{}
            }
        }
    }
    fn split_label(
        &self,
        task: TaskIdentity,
        node: novarocks_execution_types::PlanNodeId,
    ) -> Option<String> {
        let execution = task.query_execution_id();
        let grant = self
            .grant(execution)
            .filter(|grant| grant.target.action == Action::Observe)?;
        Some(format!(
            "token={} execution_id={} backend={} stage={} task={} attempt={} plan_node={}",
            grant.target.token.escape_default(),
            execution_id(execution),
            task.worker_process_id(),
            task.stage_id().get(),
            task.task_id().get(),
            execution.attempt_id().get(),
            node.get()
        ))
    }

    pub fn split_placement(&self, placement: novarocks_coordination::split::SplitPlacement<'_>) {
        let task = placement.targets[placement.chosen].task;
        let Ok(node) = novarocks_execution_types::PlanNodeId::new(placement.scan.plan_node_id())
        else {
            return;
        };
        let Some(label) = self.split_label(task, node) else {
            return;
        };
        // Never print a connector's opaque location. Only the range digest
        // may be correlated with the control fixture's object inventory.
        let key = match placement.key {
            Some(digest) if digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit()) => {
                digest
            }
            Some(_) => "opaque",
            None => "none",
        };
        let targets = placement
            .targets
            .iter()
            .map(|t| {
                format!(
                    "{}:{}:{}:{}:{}:{}:{}:{}:{}",
                    t.node_id,
                    t.task.worker_process_id(),
                    t.task.task_id().get(),
                    t.preferred,
                    t.ready,
                    t.needed,
                    t.outstanding_weight,
                    t.usage.weight,
                    t.usage.bytes
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        eprintln!(
            "{} {label} fragment={} ordinal={} catalog={} range_key={key} next={} chosen={} window_bytes={} targets={targets}",
            markers::TASK_SPLIT_PLACEMENT,
            u64::from(placement.scan.fragment_id()),
            placement.ordinal,
            placement.catalog.escape_default(),
            placement.next,
            placement.chosen,
            placement.window_bytes
        );
    }

    pub fn split_window(
        &self,
        marker: &'static str,
        progress: &novarocks_attempt::split_delivery::TaskSplitSnapshot,
        queue: novarocks_execution_types::SplitProgress,
        decision: Option<&novarocks_coordination::split::WindowDecision>,
        response_bytes: usize,
    ) {
        let Some(label) = self.split_label(progress.task, queue.plan_node_id) else {
            return;
        };
        let detail = decision
            .map(|decision| {
                let held = &decision.occupancy;
                let ledger = format!(
                    " uncovered_items={} uncovered_bytes={} used_items={} used_bytes={} used_weight={} suffix={}",
                    held.used_items - queue.queued_items,
                    held.used_bytes - queue.queued_bytes,
                    held.used_items,
                    held.used_bytes,
                    held.used_weight,
                    held.suffix,
                );
                match &decision.send {
                    Some(send) => format!(
                        "{ledger} quote_bytes={} remaining={} selected={} retained_bytes={} first={} last={} sealed={}",
                        send.operation_bytes + response_bytes,
                        held.pending_items,
                        send.selected,
                        send.retained_bytes,
                        send.first,
                        send.last,
                        send.sealed,
                    ),
                    None => format!(
                        "{ledger} pending_items={} pending_bytes={}",
                        held.pending_items, held.pending_bytes,
                    ),
                }
            })
            .unwrap_or_default();
        Self::emit_split_progress(marker, &label, progress.version, queue, &detail);
    }

    pub fn terminal_split_progress(&self, status: &novarocks_execution_types::TaskStatus) {
        for queue in status.split_progress().iter() {
            if let Some(label) = self.split_label(status.identity(), queue.plan_node_id) {
                Self::emit_split_progress(
                    markers::TASK_SPLIT_WINDOW_ADOPT,
                    &label,
                    status.version(),
                    *queue,
                    " source=terminal_publication",
                );
            }
        }
    }

    fn emit_split_progress(
        marker: &'static str,
        label: &str,
        version: novarocks_execution_types::TaskStatusVersion,
        queue: novarocks_execution_types::SplitProgress,
        detail: &str,
    ) {
        eprintln!(
            "{marker} {label} version={} queued_bytes={} queued_items={} received_through={:?} dequeued_through={:?} window_bytes={} closed={}{detail}",
            version.get(),
            queue.queued_bytes,
            queue.queued_items,
            queue.received_through,
            queue.dequeued_through,
            queue.window_bytes,
            queue.closed
        );
    }

    /// Capture the original Apply payload after admission for each physical
    /// attempt. A replay is established by comparing observations for the
    /// same operation, never inferred from a timeout or local retry decision.
    pub fn split_request(
        &self,
        intent: &novarocks_coordination::intent::OperationIntent,
        request_bytes: usize,
    ) {
        use novarocks_coordination::intent::OperationIntent;
        use novarocks_execution_types::TaskDomainUpdate;
        let OperationIntent::UpdateTask(update) = intent else {
            return;
        };
        {
            let domain = update.domain();
            let TaskDomainUpdate::SplitAssignment(split) = domain else {
                return;
            };
            let Some(label) = self.split_label(update.identity(), split.node()) else {
                return;
            };
            let Some((first, last)) = split.offer().range() else {
                return;
            };
            use novarocks_rpc_codec::operation::wire_size;
            let Ok(operation_bytes) =
                wire_size::update(update, false).and_then(wire_size::batch_item)
            else {
                return;
            };
            eprintln!(
                "{} {label} operation={} fingerprint={} request_bytes={request_bytes} operation_bytes={operation_bytes} first={} last={} sealed={}",
                markers::TASK_SPLIT_WINDOW_WIRE,
                intent.operation_id(),
                split.payload().fingerprint(),
                first.get(),
                last.get(),
                split.offer().no_more_splits()
            );
        }
    }

    pub fn read(&self, identity: TaskIdentity, method: &str, records: usize) {
        let execution = identity.query_execution_id();
        if let Some(grant) = self.grant(execution) {
            eprintln!(
                "{} token={} execution_id={} backend={} method={method} records={records}",
                markers::CONTROL_RPC_SHORT_READ,
                grant.target.token.escape_default(),
                execution_id(execution),
                identity.worker_process_id()
            );
        }
    }
}

#[cfg(novarocks_dev_controls)]
impl novarocks_coordination::runtime::ports::ControlObserver for ControlRpc {
    fn terminal_split_progress(&self, status: &novarocks_execution_types::TaskStatus) {
        self.terminal_split_progress(status)
    }

    fn panic_after_acceptance(&self, observation: &novarocks_attempt::input::OperationObservation) {
        self.panic_after_acceptance(observation)
    }
}
