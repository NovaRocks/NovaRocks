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

use crate::QueryLifecycleFaultKind;
use crate::scope::{GrantHandle, ProcessBinding};
use crate::target_binding::{
    RoleProcessReceipt, StatementExecutionBinding, StatementInputNomination, StatementTaskBinding,
    StatementWorkNomination,
};
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_execution_types::task_execution::identity::TaskIdentity;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Debug)]
pub struct FaultGrant {
    pub handle: GrantHandle,
    pub kind: QueryLifecycleFaultKind,
    pub bind: bool,
    pub replay_barrier: bool,
    pub memory_hold: Option<crate::memory::TaskHold>,
    pub remote_writer_sender: bool,
    pub left_mark_build: bool,
    pub target_session_id: String,
    pub target_process_receipt: Option<PathBuf>,
    pub root: PathBuf,
    pub backend_index: usize,
    pub statement_run_token: String,
    pub ended: Arc<AtomicBool>,
}
#[derive(Debug)]
pub struct HoldGrant {
    pub handle: GrantHandle,
    pub action: String,
    pub token: String,
    pub backend_index: usize,
    pub execution: QueryExecutionId,
    pub coordinator: Option<CoordinatorProcessId>,
    pub task: Option<(u32, u32)>,
    pub trigger_operation: Option<novarocks_execution_types::TaskOperationId>,
}
#[derive(Debug, Default, Clone)]
pub struct NominationPin {
    pub input: Option<StatementInputNomination>,
    pub statement: Option<StatementWorkNomination>,
    pub selected_writer_task: Option<TaskIdentity>,
}
/// Composition constructs this once and injects the same role-local handle
/// into only the RPC domain owners. There is no process-global accessor.
#[derive(Debug)]
pub struct RpcBindings {
    faults: Vec<FaultGrant>,
    holds: Vec<HoldGrant>,
    published_once: Mutex<HashSet<usize>>,
    nominations: Mutex<Vec<NominationPin>>,
}
impl RpcBindings {
    /// Placement reads the exact target process receipt, never a live index or ambient arm file.
    pub fn preferred_worker_process(
        &self,
        nomination: &StatementWorkNomination,
        execution: QueryExecutionId,
    ) -> Result<Option<WorkerProcessId>, String> {
        self.validate_frozen_nomination(nomination)?;
        let mut selected = None;
        for grant in self.faults.iter().filter(|grant| {
            grant.bind
                && grant.kind == QueryLifecycleFaultKind::RestartAfterNodeExecutionCreationHeader
                && grant.statement_run_token == nomination.statement_run_token
                && grant.handle.cancellation().is_active()
        }) {
            let binding = fault_binding_path(
                &grant.root,
                grant.kind,
                grant.backend_index,
                &grant.statement_run_token,
            );
            match StatementExecutionBinding::read_private(&binding) {
                Ok(bound) if bound.execution().map_err(|error| error.to_string())? != execution => {
                    continue;
                }
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(format!("read exact backend placement binding: {error}")),
            }
            let receipt = RoleProcessReceipt::read_private(
                grant
                    .target_process_receipt
                    .as_ref()
                    .ok_or("FE placement lacks its target process receipt")?,
            )
            .map_err(|error| error.to_string())?;
            if receipt.session_id != grant.target_session_id {
                return Err("FE placement receipt belongs to another target session".into());
            }
            let process = receipt
                .worker_process()
                .map_err(|error| error.to_string())?;
            if grant_retired(
                &grant.root,
                grant.kind,
                grant.backend_index,
                &grant.statement_run_token,
                &receipt.session_id,
                &receipt.launch_id,
                process,
                &grant.ended,
            )? {
                continue;
            }
            if selected.is_some_and(|previous| previous != process) {
                return Err("backend placement grants name more than one process".into());
            }
            selected = Some(process);
        }
        Ok(selected)
    }

    pub fn from_grants(handles: Vec<GrantHandle>) -> Result<Self, String> {
        let owner = handles.first().map(|handle| {
            let cancellation = handle.cancellation();
            (
                cancellation.process(),
                cancellation.session_id().to_owned(),
                cancellation.launch_id().to_owned(),
            )
        });
        for handle in &handles {
            if handle.domain() != "native" {
                return Err("RPC controls require grants in their own domain".into());
            }
            let cancellation = handle.cancellation();
            if owner.as_ref().is_some_and(|owner| {
                owner.0 != cancellation.process()
                    || owner.1 != cancellation.session_id()
                    || owner.2 != cancellation.launch_id()
            }) {
                return Err("RPC controls cannot combine distinct role launches".into());
            }
        }
        let mut faults = Vec::new();
        let mut holds = Vec::new();
        for handle in handles {
            let parameters = handle
                .parameters()
                .as_object()
                .ok_or("Fault parameters must be an object")?;
            let action = parameters
                .get("action")
                .and_then(|value| value.as_str())
                .ok_or("Fault action is missing")?;
            if matches!(
                action,
                "ingress-hold"
                    | "ingress-receive"
                    | "preparation-hold"
                    | "prepared-failure-exit-hold"
                    | "unused-create-disposal-hold"
                    | "node-execution-owner-panic-on-domain-advance"
                    | "node-execution-owner-panic-on-release"
                    | "node-execution-work-failure-on-domain-advance"
            ) {
                let preparation = matches!(
                    action,
                    "preparation-hold"
                        | "prepared-failure-exit-hold"
                        | "unused-create-disposal-hold"
                );
                let mut keys = if preparation {
                    vec![
                        "action",
                        "token",
                        "backend_index",
                        "query_id_hi",
                        "query_id_lo",
                        "attempt_id",
                        "stage_id",
                        "task_id",
                    ]
                } else {
                    vec![
                        "action",
                        "token",
                        "backend_index",
                        "query_id_hi",
                        "query_id_lo",
                        "attempt_id",
                        "coordinator_process_id",
                    ]
                };
                if matches!(
                    action,
                    "node-execution-owner-panic-on-domain-advance"
                        | "node-execution-owner-panic-on-release"
                        | "node-execution-work-failure-on-domain-advance"
                        | "unused-create-disposal-hold"
                ) {
                    keys.push("trigger_operation");
                }
                if parameters.len() != keys.len()
                    || keys.iter().any(|key| !parameters.contains_key(*key))
                {
                    return Err("Direct RPC hold target fields are invalid".into());
                }
                if !matches!(handle.cancellation().process(), ProcessBinding::Worker(_)) {
                    return Err("Direct RPC hold requires backend scope".into());
                }
                let token = parameters["token"]
                    .as_str()
                    .ok_or("Hold token is invalid")?
                    .to_owned();
                crate::registry_hold_socket_path(&token)?;
                let backend_index = parameters["backend_index"]
                    .as_u64()
                    .and_then(|value| usize::try_from(value).ok())
                    .ok_or("Hold backend index is invalid")?;
                let query = QueryId::new(
                    parameters["query_id_hi"]
                        .as_i64()
                        .ok_or("Hold query high is invalid")?,
                    parameters["query_id_lo"]
                        .as_i64()
                        .ok_or("Hold query low is invalid")?,
                );
                let attempt = AttemptId::new(
                    parameters["attempt_id"]
                        .as_u64()
                        .ok_or("Hold attempt is invalid")?,
                )
                .map_err(|error| error.to_string())?;
                let execution =
                    QueryExecutionId::new(query, attempt).map_err(|error| error.to_string())?;
                let coordinator = if preparation {
                    None
                } else {
                    Some(
                        parameters["coordinator_process_id"]
                            .as_str()
                            .ok_or("Hold coordinator identity is invalid")?
                            .parse::<CoordinatorProcessId>()
                            .map_err(|error| error.to_string())?,
                    )
                };
                let task = if preparation {
                    let stage = parameters["stage_id"]
                        .as_u64()
                        .and_then(|value| u32::try_from(value).ok())
                        .filter(|value| *value > 0)
                        .ok_or("Hold stage is invalid")?;
                    let task = parameters["task_id"]
                        .as_u64()
                        .and_then(|value| u32::try_from(value).ok())
                        .filter(|value| *value > 0)
                        .ok_or("Hold task is invalid")?;
                    Some((stage, task))
                } else {
                    None
                };
                let trigger_operation = if matches!(
                    action,
                    "node-execution-owner-panic-on-domain-advance"
                        | "node-execution-owner-panic-on-release"
                        | "node-execution-work-failure-on-domain-advance"
                        | "unused-create-disposal-hold"
                ) {
                    let values = parameters["trigger_operation"]
                        .as_array()
                        .filter(|values| values.len() == 16)
                        .ok_or("declared NodeExecution trigger operation has invalid width")?;
                    let mut bytes = [0u8; 16];
                    for (out, value) in bytes.iter_mut().zip(values) {
                        *out = value
                            .as_u64()
                            .and_then(|value| u8::try_from(value).ok())
                            .ok_or("declared NodeExecution trigger operation has invalid bytes")?;
                    }
                    Some(
                        novarocks_execution_types::TaskOperationId::try_from_bytes(bytes)
                            .map_err(|error| error.to_string())?,
                    )
                } else {
                    None
                };
                if holds.iter().any(|grant: &HoldGrant| {
                    grant.action == action && grant.execution == execution && grant.task == task
                }) {
                    return Err("duplicate Direct RPC hold target".into());
                }
                let action = action.to_owned();
                holds.push(HoldGrant {
                    handle,
                    action,
                    token,
                    backend_index,
                    execution,
                    coordinator,
                    task,
                    trigger_operation,
                });
                continue;
            }
            let bind = action.starts_with("bind-");
            let replay_barrier = match parameters.get("hold_terminal_status_until_replay") {
                None => false,
                Some(serde_json::Value::Bool(true)) if matches!(action, "task-update-terminal-ack-drop" | "bind-task-update-terminal-ack-drop") => true,
                Some(_) => return Err("terminal status refinement requires the terminal ACK-drop fault and literal true".into()),
            };
            let left_mark_build = matches!(parameters.get("task_selector"), Some(serde_json::Value::String(value)) if value == "left-mark-build");
            let remote_writer_sender = match parameters.get("task_selector") {
                None => false,
                Some(serde_json::Value::String(value))
                    if value == "left-mark-build"
                        && matches!(
                            action,
                            "join-build-before-publish-hold"
                                | "bind-join-build-before-publish-hold"
                        ) =>
                {
                    true
                }
                Some(serde_json::Value::String(value))
                    if value == "remote-writer-sender"
                        && matches!(
                            action,
                            "task-execution-failure"
                                | "bind-task-execution-failure"
                                | "create-task-before-worker-hold"
                                | "bind-create-task-before-worker-hold"
                        ) =>
                {
                    true
                }
                Some(_) => return Err(
                    "remote writer selection requires its exact Task failure or Create hold action"
                        .into(),
                ),
            };
            if matches!(
                action,
                "join-build-before-publish-hold" | "bind-join-build-before-publish-hold"
            ) && !left_mark_build
            {
                return Err(
                    "join publication hold requires an exact left-mark-build Task selector".into(),
                );
            }
            let memory_hold = if action == "task-memory-hold" {
                let hold: crate::memory::TaskHold = serde_json::from_value(
                    parameters
                        .get("memory_hold")
                        .ok_or("missing Task memory hold")?
                        .clone(),
                )
                .map_err(|e| e.to_string())?;
                hold.validate()?;
                Some(hold)
            } else {
                None
            };
            if parameters.len()
                != (if bind { 6 } else { 5 })
                    + usize::from(memory_hold.is_some())
                    + usize::from(replay_barrier)
                    + usize::from(remote_writer_sender)
            {
                return Err("Fault grant target parameters are invalid".into());
            }
            let target_process_receipt = if bind {
                let receipt = PathBuf::from(
                    parameters
                        .get("target_process_receipt")
                        .and_then(|value| value.as_str())
                        .ok_or("statement bind grant requires exact target process receipt")?,
                );
                if !receipt.is_absolute() {
                    return Err("Target process receipt must be absolute".into());
                }
                Some(receipt)
            } else {
                None
            };
            if bind
                != matches!(
                    handle.cancellation().process(),
                    ProcessBinding::Coordinator(_)
                )
            {
                return Err("Fault action does not match its actual role".into());
            }
            let target_session_id = parameters
                .get("target_session_id")
                .and_then(|value| value.as_str())
                .filter(|value| {
                    !value.is_empty()
                        && value.len() <= 128
                        && value.bytes().all(|byte| {
                            byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')
                        })
                })
                .ok_or("Fault target session identity is invalid")?
                .to_owned();
            if !bind && target_session_id != handle.cancellation().session_id() {
                return Err("Fault belongs to another role session".into());
            }
            let kind =
                QueryLifecycleFaultKind::parse(action.strip_prefix("bind-").unwrap_or(action))
                    .ok_or("Fault action is unsupported")?;
            let root = PathBuf::from(
                parameters
                    .get("root")
                    .and_then(|value| value.as_str())
                    .ok_or("Fault root is missing")?,
            );
            if !root.is_absolute() || !root.is_dir() {
                return Err("Fault root must be an existing absolute directory".into());
            }
            let backend_index = parameters
                .get("backend_index")
                .and_then(|value| value.as_u64())
                .and_then(|value| usize::try_from(value).ok())
                .ok_or("Fault backend index is invalid")?;
            let statement_run_token = parameters
                .get("statement_run_token")
                .and_then(|value| value.as_str())
                .ok_or("Fault statement run token is missing")?
                .to_owned();
            crate::registry_hold_socket_path(&statement_run_token)?;
            if faults.iter().any(|grant: &FaultGrant| {
                grant.kind == kind
                    && grant.backend_index == backend_index
                    && grant.statement_run_token == statement_run_token
            }) {
                return Err("duplicate Fault action target".into());
            }
            faults.push(FaultGrant {
                handle,
                kind,
                bind,
                replay_barrier,
                memory_hold,
                remote_writer_sender,
                left_mark_build,
                target_session_id,
                target_process_receipt,
                root,
                backend_index,
                statement_run_token,
                ended: Arc::new(AtomicBool::new(false)),
            });
        }
        let nominations = (0..faults.len())
            .map(|_| NominationPin::default())
            .collect();
        Ok(Self {
            faults,
            holds,
            published_once: Mutex::new(HashSet::new()),
            nominations: Mutex::new(nominations),
        })
    }
    /// Pin the original request input in the existing declaration-bounded slots.
    /// Observer drain/rearm does not clear this pin or spend action permission.
    pub fn pin_statement_input(&self, input: &StatementInputNomination) -> Result<(), String> {
        input.validate().map_err(|error| error.to_string())?;
        let coordinator = input
            .coordinator_process()
            .map_err(|error| error.to_string())?;
        let mut frozen = self
            .nominations
            .lock()
            .map_err(|_| "First backend nomination lock failed")?;
        let matching = self
            .faults
            .iter()
            .enumerate()
            .filter(|(_, grant)| {
                grant.bind && grant.statement_run_token == input.statement_run_token
            })
            .collect::<Vec<_>>();
        for (index, grant) in &matching {
            Self::validate_input_owner(grant, input, coordinator)?;
            if frozen[*index]
                .input
                .as_ref()
                .is_some_and(|original| original != input)
            {
                return Err("Original statement input replacement refused".into());
            }
        }
        for (index, _) in matching {
            frozen[index].input.get_or_insert_with(|| input.clone());
        }
        Ok(())
    }

    fn validate_input_owner(
        grant: &FaultGrant,
        input: &StatementInputNomination,
        coordinator: CoordinatorProcessId,
    ) -> Result<(), String> {
        let cancellation = grant.handle.cancellation();
        if !cancellation.is_active() {
            return Err("First backend nomination session is closed".into());
        }
        if cancellation.process() != ProcessBinding::Coordinator(coordinator)
            || cancellation.session_id() != input.target_session_id
            || cancellation.launch_id() != input.target_launch_id
        {
            return Err("Nomination belongs to another coordinator role session".into());
        }
        Ok(())
    }

    /// Freeze the actual generation only after the real request extends the
    /// immutable arm input. This performs no I/O or action claim.
    pub fn nominate_statement(
        &self,
        input: &StatementInputNomination,
        nomination: &StatementWorkNomination,
    ) -> Result<(), String> {
        input
            .validate_statement(nomination)
            .map_err(|error| error.to_string())?;
        let coordinator = input
            .coordinator_process()
            .map_err(|error| error.to_string())?;
        let mut frozen = self
            .nominations
            .lock()
            .map_err(|_| "First backend nomination lock failed")?;
        let matching = self
            .faults
            .iter()
            .enumerate()
            .filter(|(_, grant)| {
                grant.bind && grant.statement_run_token == input.statement_run_token
            })
            .collect::<Vec<_>>();
        for (index, grant) in &matching {
            Self::validate_input_owner(grant, input, coordinator)?;
            match frozen[*index].input.as_ref() {
                Some(original) if original == input => {}
                Some(_) => return Err("Original statement input replacement refused".into()),
                None => {
                    return Err("backend statement input was not pinned before nomination".into());
                }
            }
            if frozen[*index]
                .statement
                .as_ref()
                .is_some_and(|original| original != nomination)
            {
                return Err("first statement nomination replacement refused".into());
            }
        }
        for (index, _) in matching {
            frozen[index]
                .statement
                .get_or_insert_with(|| nomination.clone());
        }
        Ok(())
    }
    fn validate_frozen_nomination(
        &self,
        nomination: &StatementWorkNomination,
    ) -> Result<(), String> {
        nomination.validate().map_err(|error| error.to_string())?;
        let coordinator = nomination
            .coordinator_process()
            .map_err(|error| error.to_string())?;
        let frozen = self
            .nominations
            .lock()
            .map_err(|_| "First backend nomination lock failed")?;
        for (index, grant) in self.faults.iter().enumerate().filter(|(_, grant)| {
            grant.bind && grant.statement_run_token == nomination.statement_run_token
        }) {
            let cancellation = grant.handle.cancellation();
            if cancellation.process() != ProcessBinding::Coordinator(coordinator)
                || cancellation.session_id() != nomination.target_session_id
            {
                return Err("Nomination belongs to another coordinator role session".into());
            }
            match frozen[index].statement.as_ref() {
                Some(original) if original == nomination => {}
                Some(_) => {
                    return Err(
                        "Execution does not match the frozen first statement nomination".into(),
                    );
                }
                None => return Err("backend statement was not nominated before execution".into()),
            }
        }
        Ok(())
    }

    /// Called only after Query Control matched the previously nominated
    /// connection/SQL/epoch/generation. This publishes no permission for BE.
    pub fn publish_nominated_binding(
        &self,
        nomination: &StatementWorkNomination,
        process: WorkerProcessId,
        execution: QueryExecutionId,
    ) -> Result<usize, String> {
        self.publish_binding(nomination, process, execution, None, false)
    }

    pub fn needs_remote_writer_selection(
        &self,
        nomination: &StatementWorkNomination,
    ) -> Result<bool, String> {
        self.validate_frozen_nomination(nomination)?;
        let pins = self
            .nominations
            .lock()
            .map_err(|_| "First backend nomination lock failed")?;
        Ok(self.faults.iter().enumerate().any(|(index, grant)| {
            grant.bind
                && grant.remote_writer_sender
                && !grant.left_mark_build
                && grant.statement_run_token == nomination.statement_run_token
                && grant.handle.cancellation().is_active()
                && pins[index].selected_writer_task.is_none()
        }))
    }

    pub fn publish_nominated_writer_task(
        &self,
        nomination: &StatementWorkNomination,
        task: TaskIdentity,
        remote_destination: WorkerProcessId,
    ) -> Result<usize, String> {
        self.publish_binding(
            nomination,
            task.worker_process_id(),
            task.query_execution_id(),
            Some((task, remote_destination)),
            false,
        )
    }

    pub fn needs_mark_join_selection(
        &self,
        nomination: &StatementWorkNomination,
    ) -> Result<bool, String> {
        self.validate_frozen_nomination(nomination)?;
        let pins = self
            .nominations
            .lock()
            .map_err(|_| "First backend nomination lock failed")?;
        Ok(self.faults.iter().enumerate().any(|(index, grant)| {
            grant.bind
                && grant.left_mark_build
                && grant.statement_run_token == nomination.statement_run_token
                && grant.handle.cancellation().is_active()
                && pins[index].selected_writer_task.is_none()
        }))
    }
    pub fn publish_nominated_mark_join_task(
        &self,
        nomination: &StatementWorkNomination,
        task: TaskIdentity,
        destination: WorkerProcessId,
    ) -> Result<usize, String> {
        self.publish_binding(
            nomination,
            task.worker_process_id(),
            task.query_execution_id(),
            Some((task, destination)),
            true,
        )
    }

    fn publish_binding(
        &self,
        nomination: &StatementWorkNomination,
        process: WorkerProcessId,
        execution: QueryExecutionId,
        selected: Option<(TaskIdentity, WorkerProcessId)>,
        mark_selection: bool,
    ) -> Result<usize, String> {
        self.validate_frozen_nomination(nomination)?;
        let mut published = 0;
        let mut published_once = self
            .published_once
            .lock()
            .map_err(|_| "Nomination state lock failed")?;
        for (index, grant) in self.faults.iter().enumerate().filter(|(_, grant)| {
            grant.bind
                && grant.remote_writer_sender == selected.is_some()
                && grant.left_mark_build == mark_selection
                && grant.statement_run_token == nomination.statement_run_token
                && grant.handle.cancellation().is_active()
        }) {
            // A spent grant is not permission for a replan or replacement.
            // It cannot republish the old selected statement onto a new attempt.
            if published_once.contains(&index) {
                continue;
            }
            let receipt = RoleProcessReceipt::read_private(
                grant
                    .target_process_receipt
                    .as_ref()
                    .ok_or("statement bind grant has no exact process receipt")?,
            )
            .map_err(|error| format!("read exact Target process receipt: {error}"))?;
            if receipt.session_id != grant.target_session_id {
                return Err("Target receipt belongs to another session".into());
            }
            let target = receipt.worker_process().map_err(|error| {
                format!("Target receipt is not an authenticated backend: {error}")
            })?;
            if target != process {
                continue;
            }
            if grant_retired(
                &grant.root,
                grant.kind,
                grant.backend_index,
                &grant.statement_run_token,
                &receipt.session_id,
                &receipt.launch_id,
                process,
                &grant.ended,
            )? {
                continue;
            }
            if let Some((task, _)) = selected {
                // Refine the existing finite nomination pins once for this
                // statement, without spending unselected candidate grants.
                let mut pins = self
                    .nominations
                    .lock()
                    .map_err(|_| "First backend nomination lock failed")?;
                let same_selection = |candidate: &FaultGrant| {
                    candidate.bind
                        && candidate.remote_writer_sender
                        && candidate.left_mark_build == mark_selection
                        && candidate.statement_run_token == nomination.statement_run_token
                };
                if self
                    .faults
                    .iter()
                    .enumerate()
                    .filter(|(_, candidate)| same_selection(candidate))
                    .any(|(index, _)| {
                        pins[index]
                            .selected_writer_task
                            .is_some_and(|old| old != task)
                    })
                {
                    return Ok(published);
                }
                for (index, _) in self
                    .faults
                    .iter()
                    .enumerate()
                    .filter(|(_, candidate)| same_selection(candidate))
                {
                    pins[index].selected_writer_task = Some(task);
                }
            }
            let mut permission = grant
                .handle
                .claim_once(grant.handle.cancellation().process())
                .map_err(|error| error.to_string())?;
            let binding = StatementExecutionBinding::new(
                grant.target_session_id.clone(),
                grant.statement_run_token.clone(),
                grant.backend_index,
                process,
                execution,
            )
            .map_err(|error| error.to_string())?;
            let path = fault_binding_path(
                &grant.root,
                grant.kind,
                grant.backend_index,
                &grant.statement_run_token,
            );
            if let Some((task, destination)) = selected {
                StatementTaskBinding::new(
                    binding.clone(),
                    task.stage_id(),
                    task.task_id(),
                    destination,
                )
                .map_err(|error| error.to_string())?
                .write_private(&path.with_extension("task.json"))
                .map_err(|error| format!("publish exact Task selection: {error}"))?;
            }
            // The existing execution binding becomes visible only after its
            // complete narrowing record, so BE cannot consume a wider grant.
            binding
                .write_private(&path)
                .map_err(|error| format!("publish nominated Fault: {error}"))?;
            permission.record_hit().map_err(|error| error.to_string())?;
            published_once.insert(index);
            published += 1;
        }
        Ok(published)
    }

    pub fn into_grants(self) -> (Vec<FaultGrant>, Vec<HoldGrant>) {
        (self.faults, self.holds)
    }

    pub fn nominations(&self) -> Vec<NominationPin> {
        self.nominations.lock().unwrap().clone()
    }

    pub fn has_publications(&self) -> bool {
        !self.published_once.lock().unwrap().is_empty()
    }
}
/// The unique role/action/token target is the finite grant's key. This record
/// retires that permission without inventing an execution or proving Work exit.
pub fn grant_retired(
    root: &Path,
    kind: QueryLifecycleFaultKind,
    index: usize,
    token: &str,
    session: &str,
    launch: &str,
    process: WorkerProcessId,
    ended: &AtomicBool,
) -> Result<bool, String> {
    use std::io::Read;
    if ended.load(Ordering::Acquire) {
        return Ok(true);
    }
    let path = fault_binding_path(root, kind, index, token).with_extension("retired.json");
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = match options.open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(format!("open Grant retirement: {error}")),
    };
    let metadata = file.metadata().map_err(|error| error.to_string())?;
    if !metadata.is_file() || metadata.len() > 4096 {
        return Err("Grant retirement must be a bounded regular file".into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o077 != 0 {
            return Err("Grant retirement must be private".into());
        }
    }
    let mut bytes = Vec::new();
    file.take(4097)
        .read_to_end(&mut bytes)
        .map_err(|error| error.to_string())?;
    if bytes.len() > 4096 {
        return Err("Grant retirement exceeds byte bound".into());
    }
    let value: serde_json::Value = serde_json::from_slice(&bytes)
        .map_err(|error| format!("decode Grant retirement: {error}"))?;
    let keys = [
        "schema_version",
        "event",
        "domain",
        "action",
        "target_session_id",
        "target_launch_id",
        "statement_run_token",
        "backend_index",
        "worker_process_id",
    ];
    let object = value
        .as_object()
        .ok_or("Grant retirement must be an object")?;
    if object.len() != keys.len()
        || object.keys().any(|key| !keys.contains(&key.as_str()))
        || value["schema_version"] != 1
        || value["event"] != "grant-retired"
        || value["domain"] != "native"
        || value["action"] != kind.as_str()
        || value["target_session_id"] != session
        || value["target_launch_id"] != launch
        || value["statement_run_token"] != token
        || value["backend_index"] != index
        || value["worker_process_id"] != process.to_string()
    {
        return Err("Grant retirement names another finite role/action/token target".into());
    }
    ended.store(true, Ordering::Release);
    Ok(true)
}

pub fn fault_binding_path(
    root: &Path,
    kind: QueryLifecycleFaultKind,
    backend_index: usize,
    run_token: &str,
) -> PathBuf {
    root.join(format!(
        "be-{backend_index}.rpc-fault-{}.{}.execution.json",
        kind.as_str(),
        run_token
    ))
}
