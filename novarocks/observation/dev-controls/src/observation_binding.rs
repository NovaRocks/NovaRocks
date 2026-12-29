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

//! Finite rpc-owned observations and independent catalog fault permissions.

use crate::scope::{GrantHandle, ProcessBinding};
use crate::target_binding::{
    RoleProcessReceipt, StatementExecutionBinding, StatementInputNomination,
    StatementWorkNomination,
};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::QueryExecutionId;
use novarocks_observation_markers::ObservationAction;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
pub const DOMAIN: &str = "execution-observation";
const MAX_EVENTS: usize = 16_384;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Action {
    TaskProtocol,
    RootAcknowledgement,
    NodeExecutionLifecycle,
    Reader,
    Writer,
    CatalogMaterialization,
    CatalogLifecycle,
    ExchangeSnapshot,
    CatalogHold,
    CatalogFailure,
}
impl Action {
    pub fn parse(value: &str) -> Result<Self, String> {
        Ok(match value {
            value if value == ObservationAction::TaskProtocol.as_str() => Self::TaskProtocol,
            value if value == ObservationAction::RootAcknowledgement.as_str() => {
                Self::RootAcknowledgement
            }
            value if value == ObservationAction::NodeExecutionLifecycle.as_str() => {
                Self::NodeExecutionLifecycle
            }
            value if value == ObservationAction::ReaderMarker.as_str() => Self::Reader,
            value if value == ObservationAction::WriterMarker.as_str() => Self::Writer,
            value if value == ObservationAction::CatalogMaterialization.as_str() => {
                Self::CatalogMaterialization
            }
            value if value == ObservationAction::CatalogLifecycle.as_str() => {
                Self::CatalogLifecycle
            }
            value if value == ObservationAction::ExchangeSnapshot.as_str() => {
                Self::ExchangeSnapshot
            }
            "catalog-hold" => Self::CatalogHold,
            "catalog-failure" => Self::CatalogFailure,
            _ => return Err("unknown or unsupported Execution observation action".into()),
        })
    }
    pub fn name(self) -> &'static str {
        match self {
            Self::TaskProtocol => ObservationAction::TaskProtocol.as_str(),
            Self::RootAcknowledgement => ObservationAction::RootAcknowledgement.as_str(),
            Self::NodeExecutionLifecycle => ObservationAction::NodeExecutionLifecycle.as_str(),
            Self::Reader => ObservationAction::ReaderMarker.as_str(),
            Self::Writer => ObservationAction::WriterMarker.as_str(),
            Self::CatalogMaterialization => ObservationAction::CatalogMaterialization.as_str(),
            Self::CatalogLifecycle => ObservationAction::CatalogLifecycle.as_str(),
            Self::ExchangeSnapshot => ObservationAction::ExchangeSnapshot.as_str(),
            Self::CatalogHold => "catalog-hold",
            Self::CatalogFailure => "catalog-failure",
        }
    }
    pub fn injection(self) -> bool {
        matches!(self, Self::CatalogHold | Self::CatalogFailure)
    }
}

#[derive(Default, Clone)]
pub struct NominationPin {
    pub input: Option<StatementInputNomination>,
    pub statement: Option<StatementWorkNomination>,
}
pub struct Authorized {
    pub grant: GrantHandle,
    pub action: Action,
    pub bind: bool,
    pub root: PathBuf,
    pub backend_index: usize,
    pub run_token: String,
    pub target_session_id: String,
    pub max_events: usize,
    pub memory_events_only: bool,
    pub attempt_id: Option<u64>,
    pub direct_execution: Option<QueryExecutionId>,
    pub target_process_receipt: Option<PathBuf>,
    frozen_nomination: Mutex<NominationPin>,
}

pub struct ObservationBindings {
    process: ProcessBinding,
    actions: Vec<Authorized>,
    nominated_queries: Mutex<HashMap<String, novarocks_execution_types::QueryId>>,
}
impl std::fmt::Debug for ObservationBindings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObservationBindings")
            .field("process", &self.process)
            .field("actions", &self.actions.len())
            .finish()
    }
}

impl ObservationBindings {
    pub fn from_grants(grants: Vec<GrantHandle>) -> Result<Self, String> {
        let first = grants
            .first()
            .ok_or("backend observations require finite grants")?
            .cancellation();
        let process = first.process();
        let session = first.session_id().to_string();
        let launch = first.launch_id().to_string();
        let mut actions: Vec<Authorized> = Vec::new();
        for grant in grants {
            if grant.domain() != DOMAIN {
                return Err("grant belongs to another Execution observation domain".into());
            }
            let cancellation = grant.cancellation();
            if cancellation.process() != process
                || cancellation.session_id() != session
                || cancellation.launch_id() != launch
            {
                return Err("backend observations cannot combine role launches".into());
            }
            let object = grant
                .parameters()
                .as_object()
                .ok_or("Execution observation parameters must be an object")?;
            let text = |key: &str| {
                object
                    .get(key)
                    .and_then(serde_json::Value::as_str)
                    .filter(|value| !value.is_empty())
                    .ok_or_else(|| format!("Execution observation grant requires {key}"))
            };
            let name = text("action")?;
            let bind = name.starts_with("bind-");
            let action = Action::parse(name.strip_prefix("bind-").unwrap_or(name))?;
            if bind != matches!(process, ProcessBinding::Coordinator(_)) {
                return Err("Execution observation action does not match its actual role".into());
            }
            let direct = object.contains_key("query_execution");
            if direct && (bind || action.injection()) {
                return Err("direct Query identity requires a BE observation action".into());
            }
            if direct && action == Action::NodeExecutionLifecycle {
                return Err(
                    "NodeExecution lifecycle observation requires the selected statement binding"
                        .into(),
                );
            }
            let allowed = if direct {
                &[
                    "action",
                    "root",
                    "backend_index",
                    "target_session_id",
                    "max_events",
                    "query_execution",
                ][..]
            } else if bind {
                &[
                    "action",
                    "root",
                    "backend_index",
                    "statement_run_token",
                    "target_session_id",
                    "target_process_receipt",
                    "attempt_id",
                ][..]
            } else if action.injection() {
                &[
                    "action",
                    "root",
                    "backend_index",
                    "statement_run_token",
                    "target_session_id",
                    "attempt_id",
                ][..]
            } else {
                &[
                    "action",
                    "root",
                    "backend_index",
                    "statement_run_token",
                    "target_session_id",
                    "max_events",
                    "memory_events_only",
                    "attempt_id",
                ][..]
            };
            let target_process_receipt = if bind {
                let path = PathBuf::from(text("target_process_receipt")?);
                if !path.is_absolute() {
                    return Err("target role receipt path must be absolute".into());
                }
                Some(path)
            } else {
                None
            };
            if object.keys().any(|key| !allowed.contains(&key.as_str())) {
                return Err("unknown Execution observation parameter".into());
            }
            let root = PathBuf::from(text("root")?);
            if !root.is_absolute() {
                return Err("Execution observation root must be absolute".into());
            }
            let backend_index = object
                .get("backend_index")
                .and_then(serde_json::Value::as_u64)
                .and_then(|n| usize::try_from(n).ok())
                .ok_or("Execution observation grant requires backend_index")?;
            let direct_execution = if direct {
                let value = object["query_execution"]
                    .as_object()
                    .ok_or("direct query_execution must be an object")?;
                if value.len() != 3
                    || value.keys().any(|key| {
                        !["query_id_hi", "query_id_lo", "attempt_id"].contains(&key.as_str())
                    })
                {
                    return Err("direct query_execution requires exact identity fields".into());
                }
                let hi = value["query_id_hi"]
                    .as_i64()
                    .ok_or("direct query_id_hi must be an i64")?;
                let lo = value["query_id_lo"]
                    .as_i64()
                    .ok_or("direct query_id_lo must be an i64")?;
                let attempt = value["attempt_id"]
                    .as_u64()
                    .ok_or("direct attempt_id must be positive")?;
                Some(
                    QueryExecutionId::new(
                        novarocks_execution_types::QueryId::new(hi, lo),
                        novarocks_execution_types::AttemptId::new(attempt)
                            .map_err(|error| error.to_string())?,
                    )
                    .map_err(|error| error.to_string())?,
                )
            } else {
                None
            };
            let run_token = if direct {
                String::new()
            } else {
                text("statement_run_token")?.to_string()
            };
            // Optional exact refinement of the existing actual first-attempt
            // binding. Each declared ordinal owns a separate once grant.
            let attempt_id = object
                .get("attempt_id")
                .map(|value| {
                    let id = value
                        .as_u64()
                        .ok_or("Execution observation attempt_id must be an integer")?;
                    novarocks_execution_types::AttemptId::new(id)
                        .map_err(|_| "Execution observation attempt_id must be positive")?;
                    Ok::<_, &str>(id)
                })
                .transpose()?;
            if run_token.len() > 256
                || !run_token
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
            {
                return Err("invalid Execution observation statement token".into());
            }
            let target_session_id = text("target_session_id")?.to_string();
            if !bind && target_session_id != session {
                return Err("Execution observation grant names another backend session".into());
            }
            let memory_events_only = match object.get("memory_events_only") {
                None => false,
                Some(serde_json::Value::Bool(true)) if action == Action::ExchangeSnapshot => true,
                Some(_) => return Err("memory events require a selected Exchange snapshot".into()),
            };
            let max_events = if bind || action.injection() {
                1
            } else {
                object
                    .get("max_events")
                    .and_then(serde_json::Value::as_u64)
                    .and_then(|n| usize::try_from(n).ok())
                    .filter(|n| *n > 0 && *n <= MAX_EVENTS)
                    .ok_or("Execution observation grant needs a bounded positive max_events")?
            };
            if !bind && action == Action::NodeExecutionLifecycle && max_events < 2 {
                return Err(
                    "NodeExecution lifecycle grant needs both observation positions".into(),
                );
            }
            if actions.iter().any(|old| {
                old.action == action
                    && old.bind == bind
                    && old.backend_index == backend_index
                    && old.run_token == run_token
                    && old.direct_execution == direct_execution
                    && (old.attempt_id == attempt_id
                        || old.attempt_id.is_none()
                        || attempt_id.is_none())
            }) {
                return Err("duplicate or conflicting Execution observation grant".into());
            }
            actions.push(Authorized {
                grant,
                action,
                bind,
                root,
                backend_index,
                run_token,
                target_session_id,
                max_events,
                memory_events_only,
                attempt_id,
                direct_execution,
                target_process_receipt,
                frozen_nomination: Mutex::new(NominationPin::default()),
            });
        }
        Ok(Self {
            process,
            actions,
            nominated_queries: Mutex::new(HashMap::new()),
        })
    }

    /// Pin request input in the existing finite slots without creating an
    /// observation, writing evidence, or claiming action permission.
    pub fn pin_statement_input(&self, input: &StatementInputNomination) -> Result<(), String> {
        input.validate().map_err(|error| error.to_string())?;
        let coordinator = input
            .coordinator_process()
            .map_err(|error| error.to_string())?;
        let matching = self
            .actions
            .iter()
            .filter(|authorized| {
                authorized.bind && authorized.run_token == input.statement_run_token
            })
            .collect::<Vec<_>>();
        let mut pins = Vec::with_capacity(matching.len());
        for authorized in matching {
            Self::validate_input_owner(authorized, input, coordinator)?;
            let pin = authorized
                .frozen_nomination
                .lock()
                .map_err(|_| "Nomination lock failed")?;
            if pin.input.as_ref().is_some_and(|original| original != input) {
                return Err("Original statement input replacement refused".into());
            }
            pins.push(pin);
        }
        // Keep all matching slot locks until validation completes, so an
        // error cannot leave a partially pinned domain.
        for pin in &mut pins {
            pin.input.get_or_insert_with(|| input.clone());
        }
        Ok(())
    }

    fn validate_input_owner(
        authorized: &Authorized,
        input: &StatementInputNomination,
        coordinator: novarocks_cluster_types::CoordinatorProcessId,
    ) -> Result<(), String> {
        let cancellation = authorized.grant.cancellation();
        if !cancellation.is_active() {
            return Err("backend statement nomination session is closed".into());
        }
        if cancellation.process() != ProcessBinding::Coordinator(coordinator)
            || cancellation.session_id() != input.target_session_id
            || cancellation.launch_id() != input.target_launch_id
        {
            return Err("Nomination belongs to another FE session".into());
        }
        Ok(())
    }

    /// Backend evidence and action claims remain separate later operations.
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
        let matching = self
            .actions
            .iter()
            .filter(|authorized| {
                authorized.bind && authorized.run_token == input.statement_run_token
            })
            .collect::<Vec<_>>();
        let mut pins = Vec::with_capacity(matching.len());
        for authorized in matching {
            Self::validate_input_owner(authorized, input, coordinator)?;
            let pin = authorized
                .frozen_nomination
                .lock()
                .map_err(|_| "Nomination lock failed")?;
            match pin.input.as_ref() {
                Some(original) if original == input => {}
                Some(_) => return Err("Original statement input replacement refused".into()),
                None => {
                    return Err("backend statement input was not pinned before nomination".into());
                }
            }
            if pin
                .statement
                .as_ref()
                .is_some_and(|original| original != nomination)
            {
                return Err("Nominated statement generation replacement refused".into());
            }
            pins.push(pin);
        }
        for pin in &mut pins {
            pin.statement.get_or_insert_with(|| nomination.clone());
        }
        Ok(())
    }

    /// Called only for the exact armed statement and selected live placement.
    pub fn publish_nominated_binding(
        &self,
        action: &str,
        nomination: &StatementWorkNomination,
        process: WorkerProcessId,
        execution: QueryExecutionId,
    ) -> Result<bool, String> {
        nomination
            .validate()
            .map_err(|error| format!("statement publish nomination is invalid: {error}"))?;
        let action = Action::parse(action)?;
        for authorized in &self.actions {
            if !authorized.bind
                || authorized.action != action
                || authorized.run_token != nomination.statement_run_token
                || authorized
                    .attempt_id
                    .is_some_and(|id| id != execution.attempt_id().get())
            {
                continue;
            }
            let frozen = authorized
                .frozen_nomination
                .lock()
                .map_err(|_| "Nomination lock failed")?;
            if frozen.statement.as_ref() != Some(nomination) {
                return Err(
                    "published statement differs from the frozen original statement".into(),
                );
            }
            if !authorized.grant.cancellation().is_active() {
                return Err("backend statement nomination session is closed".into());
            }
            drop(frozen);
            let receipt = RoleProcessReceipt::read_private(
                authorized
                    .target_process_receipt
                    .as_ref()
                    .ok_or("FE binding grant lacks its target role receipt")?,
            )
            .map_err(|error| format!("read exact target role receipt: {error}"))?;
            if receipt.session_id != authorized.target_session_id {
                return Err("target role receipt names another backend session".into());
            }
            if receipt
                .worker_process()
                .map_err(|error| error.to_string())?
                != process
            {
                continue;
            }
            // All finite attempt slots for one nominated statement refine
            // the same logical query, including across backend placements.
            let mut queries = self
                .nominated_queries
                .lock()
                .map_err(|_| "nominated logical query lock failed")?;
            if let Some(original) = queries.get(&authorized.run_token) {
                if *original != execution.query_id() {
                    return Err("Nominated statement changed its logical query identity".into());
                }
            } else {
                queries.insert(authorized.run_token.clone(), execution.query_id());
            }
            drop(queries);
            let mut claim = authorized
                .grant
                .claim_once(self.process)
                .map_err(|error| error.to_string())?;
            let binding = StatementExecutionBinding::new(
                authorized.target_session_id.clone(),
                authorized.run_token.clone(),
                authorized.backend_index,
                process,
                execution,
            )
            .map_err(|error| error.to_string())?;
            let path = authorized.binding_path();
            if let Err(error) = binding.write_private(&path) {
                if error.kind() != std::io::ErrorKind::AlreadyExists {
                    return Err(format!(
                        "publish exact Execution observation nomination: {error}"
                    ));
                }
                let existing = StatementExecutionBinding::read_private(&path)
                    .map_err(|error| format!("read existing exact Nomination: {error}"))?;
                if existing.target_session_id != binding.target_session_id
                    || existing.statement_run_token != binding.statement_run_token
                    || existing.backend_index != binding.backend_index
                    || existing.process().map_err(|error| error.to_string())?
                        != binding.process().map_err(|error| error.to_string())?
                    || existing.execution().map_err(|error| error.to_string())?
                        != binding.execution().map_err(|error| error.to_string())?
                {
                    return Err(
                        "Nomination conflicts with another generation/session/process".into(),
                    );
                }
            }
            claim.record_hit().map_err(|error| error.to_string())?;
            return Ok(true);
        }
        Ok(false)
    }

    pub fn into_grants(self) -> (ProcessBinding, Vec<Authorized>) {
        (self.process, self.actions)
    }

    /// Check the original statement pin without nominating any additional backend work.
    /// Admission precedes the first execution. Require the already frozen
    /// client input, without nominating a task or activating a control.
    pub fn observes_admission(&self, input: &StatementInputNomination) -> bool {
        self.actions.iter().any(|slot| {
            slot.bind
                && slot.action == Action::TaskProtocol
                && slot.run_token == input.statement_run_token
                && slot.grant.cancellation().is_active()
                && slot
                    .frozen_nomination
                    .lock()
                    .is_ok_and(|pin| pin.input.as_ref() == Some(input))
        })
    }

    pub fn observes_task_usage(&self, nomination: &StatementWorkNomination) -> bool {
        self.actions.iter().any(|slot| {
            slot.bind
                && slot.action == Action::TaskProtocol
                && slot.run_token == nomination.statement_run_token
                && slot.grant.cancellation().is_active()
                && slot
                    .frozen_nomination
                    .lock()
                    .is_ok_and(|pin| pin.statement.as_ref() == Some(nomination))
        })
    }

    pub fn nominations(&self) -> Vec<NominationPin> {
        self.actions
            .iter()
            .map(|slot| slot.frozen_nomination.lock().unwrap().clone())
            .collect()
    }

    pub fn has_nominated_queries(&self) -> bool {
        !self.nominated_queries.lock().unwrap().is_empty()
    }
}
impl Authorized {
    pub fn binding_path(&self) -> PathBuf {
        attempt_binding_path(
            &self.root,
            self.action.name(),
            self.backend_index,
            &self.run_token,
            self.attempt_id,
        )
    }
    pub fn matches(
        &self,
        process: ProcessBinding,
        execution: QueryExecutionId,
    ) -> Result<bool, String> {
        if !self.grant.cancellation().is_active() {
            return Ok(false);
        }
        if let Some(target) = self.direct_execution {
            return Ok(execution == target && self.grant.cancellation().process() == process);
        }
        if self
            .attempt_id
            .is_some_and(|id| id != execution.attempt_id().get())
        {
            return Ok(false);
        }
        let binding = match StatementExecutionBinding::read_private(&self.binding_path()) {
            Ok(binding) => binding,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(format!("read Execution observation nomination: {error}")),
        };
        Ok(binding.target_session_id == self.target_session_id
            && binding.statement_run_token == self.run_token
            && binding.backend_index == self.backend_index
            && process
                == ProcessBinding::Worker(binding.process().map_err(|error| error.to_string())?)
            && binding.execution().map_err(|error| error.to_string())? == execution)
    }
}
pub fn binding_path(root: &Path, action: &str, backend_index: usize, run_token: &str) -> PathBuf {
    attempt_binding_path(root, action, backend_index, run_token, None)
}
pub fn attempt_binding_path(
    root: &Path,
    action: &str,
    backend_index: usize,
    run_token: &str,
    attempt_id: Option<u64>,
) -> PathBuf {
    {
        let _ = action;
        match attempt_id {
            Some(attempt) => root.join(format!(
                "{run_token}-be{backend_index}-attempt{attempt}.json"
            )),
            None => root.join(format!("{run_token}-be{backend_index}.json")),
        }
    }
}
