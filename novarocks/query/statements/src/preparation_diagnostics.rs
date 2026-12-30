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

//! Authenticated, bounded statement observations for functional diagnostics.
//!
//! One explicit role-session grant owns bounded observation state.
//! Observation never controls product execution.

use novarocks_dev_controls::scope::{
    ActionClaim, ControlCancellation, GrantHandle, ProcessBinding,
};
use novarocks_dev_controls::target_binding::{
    FeedbackRejection, RejectedFeedback, StatementInputNomination, StatementWorkNomination,
};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Weak};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::api::StatementExternalEffectDisposition;
use crate::lifecycle_diagnostics::QueryLifecycleConvergenceSnapshot;
use crate::query_control::ClientQueryObservation;
use crate::session_control::{ClientQueryId, SessionToken, StatementToken};
use novarocks_execution_types::{QueryExecutionId, QueryId};
use novarocks_execution_types::{TaskIdentity, TaskStatusVersion};

#[derive(Debug, Deserialize)]
pub struct ControlRequest {
    pub run_token: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StatementObservationArmRequest {
    pub run_token: String,
    #[serde(default, deserialize_with = "deserialize_observation_target")]
    pub client_query_id: Option<String>,
    pub sql_sha256: String,
}

// An absent target is optional; an explicitly supplied null is not a target.
fn deserialize_observation_target<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum ObservationTarget {
    ClientQuery(ClientQueryId),
}

impl StatementObservationArmRequest {
    fn target(&self) -> Result<ObservationTarget, String> {
        self.client_query_id
            .as_deref()
            .ok_or_else(|| "statement observation requires a client query id".to_owned())
            .and_then(ClientQueryId::parse)
            .map(ObservationTarget::ClientQuery)
    }
}

#[derive(Debug, Serialize)]
pub struct StatementObservationResponse<S = QueryLifecycleConvergenceSnapshot> {
    pub schema_version: u8,
    pub run_token: String,
    pub work_id: Option<String>,
    pub logical_execution_id: Option<String>,
    pub execution_id: Option<String>,
    pub query_process_namespace: Option<String>,
    pub query_local_sequence: Option<u64>,
    pub attempt_id: Option<u64>,
    pub snapshot: Option<S>,
    pub root_status: Option<StatementRootStatusResponse>,
    pub finish_invocations: Option<usize>,
    pub planned_statistics_requests: Option<usize>,
    pub rejected_feedback: Option<RejectedFeedback>,
    /// Only a peek at a bound statement reads its summary.
    pub summary: Option<StatementSummary>,
}

/// What every reader of this statement sees of its progress and usage.
#[derive(Debug, Serialize)]
pub struct StatementSummary {
    pub state: &'static str,
    pub cpu_time_nanos: u64,
    pub physical_input_bytes: u64,
    pub network_input_bytes: u64,
    pub processed_rows: u64,
    pub user_memory_bytes: u64,
    pub peak_user_memory_bytes: u64,
    pub total_drivers: u64,
    pub queued_drivers: u64,
    pub runnable_drivers: u64,
    pub blocked_drivers: u64,
    pub completed_drivers: u64,
    pub fully_blocked: bool,
    pub waiting_for_memory: bool,
    pub scheduled: bool,
    pub progress_percentage: Option<f64>,
    pub running_percentage: Option<f64>,
}

impl From<ClientQueryObservation> for StatementSummary {
    fn from(row: ClientQueryObservation) -> Self {
        let sample = row.usage;
        Self {
            state: row.state.as_str(),
            cpu_time_nanos: sample.work.cpu_time_nanos,
            physical_input_bytes: sample.work.physical_input_bytes,
            network_input_bytes: sample.work.network_input_bytes,
            processed_rows: sample.work.processed_rows,
            user_memory_bytes: sample.user_memory_bytes,
            peak_user_memory_bytes: sample.peak_user_memory_bytes,
            total_drivers: sample.total_drivers,
            queued_drivers: sample.queued_drivers,
            runnable_drivers: sample.runnable_drivers,
            blocked_drivers: sample.blocked_drivers,
            completed_drivers: sample.completed_drivers,
            fully_blocked: sample.fully_blocked,
            waiting_for_memory: sample.waiting_for_memory,
            scheduled: sample.scheduled,
            progress_percentage: sample.progress_percentage,
            running_percentage: sample.running_percentage,
        }
    }
}

impl StatementObservationResponse {
    /// Only the management endpoint encodes a snapshot for the wire.
    pub fn map_snapshot<S>(
        self,
        render: impl FnOnce(QueryLifecycleConvergenceSnapshot) -> S,
    ) -> StatementObservationResponse<S> {
        StatementObservationResponse {
            schema_version: self.schema_version,
            run_token: self.run_token,
            work_id: self.work_id,
            logical_execution_id: self.logical_execution_id,
            execution_id: self.execution_id,
            query_process_namespace: self.query_process_namespace,
            query_local_sequence: self.query_local_sequence,
            attempt_id: self.attempt_id,
            planned_statistics_requests: self.planned_statistics_requests,
            snapshot: self.snapshot.map(render),
            root_status: self.root_status,
            finish_invocations: self.finish_invocations,
            rejected_feedback: self.rejected_feedback,
            summary: self.summary,
        }
    }
}

/// Scalar facts copied only by the original attempt's root-status author.
/// This value owns no execution, admission, result or cleanup authority.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StatementRootStatusObservation {
    pub root: TaskIdentity,
    pub installed: bool,
    pub status_version: TaskStatusVersion,
}

#[derive(Debug, Serialize)]
pub struct StatementRootStatusResponse {
    pub execution_id: String,
    pub stage_id: u32,
    pub task_id: u32,
    pub worker_process_id: String,
    pub installed: bool,
    pub status_version: u64,
}

/// Reads one original query, live or retained.
pub type StatementSummaryReader =
    Arc<dyn Fn(&ClientQueryId) -> Option<ClientQueryObservation> + Send + Sync>;

const MAX_STATEMENT_OBSERVERS: usize = 64;

pub type StatementInputFreezer =
    Arc<dyn Fn(&StatementInputNomination) -> Result<(), String> + Send + Sync>;
pub type StatementNominationFreezer = Arc<
    dyn Fn(&StatementInputNomination, &StatementWorkNomination) -> Result<(), String> + Send + Sync,
>;

/// An observation capability only: neither its lifetime nor its contents
/// control admission, execution, recovery, result visibility, or cleanup.
#[derive(Clone, Debug)]
pub struct StatementObservationHandle {
    run_token: String,
    generation: u64,
    owner: Option<Weak<StatementObservationOwner>>,
}

struct StatementObserver {
    generation: u64,
    session: Option<SessionToken>,
    target: ObservationTarget,
    binding_error: Option<String>,
    sql_digest: [u8; 32],
    statement: Option<StatementToken>,
    logical_query: Option<QueryId>,
    execution: Option<QueryExecutionId>,
    snapshot: Option<Box<QueryLifecycleConvergenceSnapshot>>,
    root_status: Option<StatementRootStatusObservation>,
    finish_invocations: Option<usize>,
    planned_statistics_requests: Option<usize>,
    rejected_feedback: Option<RejectedFeedback>,
}

#[derive(Default)]
struct StatementObservers {
    next_generation: u64,
    runs: BTreeMap<String, StatementObserver>,
}

impl StatementObservers {
    fn validate_arm(&self, request: &StatementObservationArmRequest) -> Result<[u8; 32], String> {
        let target = request.target()?;
        if request.run_token.is_empty()
            || request.run_token.len() > 256
            || !request
                .run_token
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        {
            return Err("statement observation token must contain 1..256 identifier bytes".into());
        }
        if self.runs.contains_key(&request.run_token)
            || self.runs.values().any(|run| run.target == target)
        {
            return Err("statement observation token or target is already armed".into());
        }
        if self.runs.len() >= MAX_STATEMENT_OBSERVERS {
            return Err("statement observation capacity exhausted".into());
        }
        if request.sql_sha256.len() != 64
            || !request
                .sql_sha256
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err("statement SQL digest must be lowercase SHA-256 hex".into());
        }
        self.next_generation
            .checked_add(1)
            .ok_or("statement observation generation exhausted")?;
        let mut sql_digest = [0u8; 32];
        for (index, byte) in sql_digest.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&request.sql_sha256[index * 2..index * 2 + 2], 16)
                .expect("validated SHA-256 hex");
        }
        Ok(sql_digest)
    }
    fn arm(
        &mut self,
        request: StatementObservationArmRequest,
        session: impl Into<Option<SessionToken>>,
    ) -> Result<(), String> {
        let sql_digest = self.validate_arm(&request)?;
        let target = request.target()?;
        let generation = self
            .next_generation
            .checked_add(1)
            .expect("arm validated the unchanged journal generation");
        self.next_generation = generation;
        self.runs.insert(
            request.run_token,
            StatementObserver {
                generation,
                session: session.into(),
                target,
                binding_error: None,
                sql_digest,
                statement: None,
                logical_query: None,
                execution: None,
                snapshot: None,
                root_status: None,
                finish_invocations: None,
                planned_statistics_requests: None,
                rejected_feedback: None,
            },
        );
        Ok(())
    }

    fn bind_statement(
        &mut self,
        statement: StatementToken,
        sql: &str,
    ) -> Option<StatementObservationHandle> {
        if statement.generation() == 0 {
            return None;
        }
        let digest: [u8; 32] = Sha256::digest(sql.as_bytes()).into();
        let (token, run) = self.runs.iter_mut().find(|(_, run)| {
            run.session == Some(statement.session()) && run.sql_digest == digest
        })?;
        if run.statement.is_some_and(|bound| bound != statement) {
            return None;
        }
        run.statement = Some(statement);
        Some(StatementObservationHandle {
            run_token: token.clone(),
            generation: run.generation,
            owner: None,
        })
    }

    fn bound_statement(&self, statement: StatementToken) -> Option<StatementObservationHandle> {
        self.runs
            .iter()
            .find(|(_, run)| run.statement == Some(statement))
            .map(|(token, run)| StatementObservationHandle {
                run_token: token.clone(),
                generation: run.generation,
                owner: None,
            })
    }

    fn run_mut(&mut self, handle: &StatementObservationHandle) -> Option<&mut StatementObserver> {
        self.runs
            .get_mut(&handle.run_token)
            .filter(|run| run.generation == handle.generation)
    }

    fn bind_attempt(&mut self, handle: &StatementObservationHandle, execution: QueryExecutionId) {
        let Some(run) = self.run_mut(handle) else {
            return;
        };
        if run.statement.is_none()
            || run
                .logical_query
                .is_some_and(|query| query != execution.query_id())
        {
            return;
        }
        if run
            .execution
            .is_some_and(|bound| bound.attempt_id().get() >= execution.attempt_id().get())
        {
            return;
        }
        run.logical_query = Some(execution.query_id());
        run.execution = Some(execution);
        run.snapshot = None;
        run.root_status = None;
        run.rejected_feedback = None;
    }

    fn root_observer_for_execution(
        &self,
        execution: QueryExecutionId,
    ) -> Option<StatementObservationHandle> {
        let (token, run) = self.runs.iter().find(|(_, run)| {
            run.execution == Some(execution)
                && run.statement.is_some()
                && run.binding_error.is_none()
        })?;
        Some(StatementObservationHandle {
            run_token: token.clone(),
            generation: run.generation,
            owner: None,
        })
    }

    fn publish_root_status(
        &mut self,
        handle: &StatementObservationHandle,
        fact: StatementRootStatusObservation,
    ) {
        let Some(run) = self.run_mut(handle) else {
            return;
        };
        if run.statement.is_none()
            || run.binding_error.is_some()
            || run.execution != Some(fact.root.query_execution_id())
        {
            return;
        }
        if run.root_status.is_some_and(|previous| {
            previous.root != fact.root
                || previous.status_version > fact.status_version
                || (previous.installed && !fact.installed)
        }) {
            return;
        }
        run.root_status = Some(fact);
    }

    fn publish(&mut self, snapshot: &QueryLifecycleConvergenceSnapshot) {
        for run in self.runs.values_mut() {
            if run.execution == Some(snapshot.execution_id) && run.snapshot.is_none() {
                run.snapshot = Some(Box::new(snapshot.clone()));
            }
        }
    }

    fn response(&self, token: &str) -> Result<StatementObservationResponse, String> {
        let run = self
            .runs
            .get(token)
            .ok_or_else(|| "statement observation token is not armed".to_owned())?;
        if let Some(error) = &run.binding_error {
            return Err(error.clone());
        }
        let attribution =
            run.execution
                .map(|execution| {
                    execution.query_id().process_attribution().ok_or_else(|| {
                        "observed execution has no exact process attribution".to_owned()
                    })
                })
                .transpose()?;
        let snapshot = run.snapshot.as_deref().map(|snapshot| {
            debug_assert_eq!(run.execution, Some(snapshot.execution_id));
            snapshot.clone()
        });
        Ok(StatementObservationResponse {
            schema_version: 1,
            run_token: token.to_owned(),
            work_id: run.statement.map(|statement| match &run.target {
                ObservationTarget::ClientQuery(query) => format!(
                    "client-query:{}:{}:{}",
                    query,
                    statement.session().key().get(),
                    statement.generation()
                ),
            }),
            logical_execution_id: run
                .logical_query
                .map(|query| format!("{}:{}", query.high(), query.low())),
            execution_id: run.execution.map(|execution| {
                format!(
                    "{}:{}:{}",
                    execution.query_id().high(),
                    execution.query_id().low(),
                    execution.attempt_id().get()
                )
            }),
            query_process_namespace: attribution
                .map(|attribution| attribution.namespace().to_string()),
            query_local_sequence: attribution.map(|attribution| attribution.sequence().get()),
            attempt_id: run.execution.map(|execution| execution.attempt_id().get()),
            snapshot,
            finish_invocations: run.finish_invocations,
            planned_statistics_requests: run.planned_statistics_requests,
            rejected_feedback: run.rejected_feedback.clone(),
            summary: None,
            root_status: run.root_status.map(|fact| {
                let execution = fact.root.query_execution_id();
                StatementRootStatusResponse {
                    execution_id: format!(
                        "{}:{}:{}",
                        execution.query_id().high(),
                        execution.query_id().low(),
                        execution.attempt_id().get()
                    ),
                    stage_id: fact.root.stage_id().get(),
                    task_id: fact.root.task_id().get(),
                    worker_process_id: fact.root.worker_process_id().to_string(),
                    installed: fact.installed,
                    status_version: fact.status_version.get(),
                }
            }),
        })
    }

    fn drain(&mut self, token: &str) -> Result<StatementObservationResponse, String> {
        let response = self.response(token);
        self.runs.remove(token);
        response
    }
}

/// The role composition passes this owner explicitly to HTTP and statement callers.
/// A closed session invalidates every old handle and releases the bounded journal.
pub struct StatementObservationOwner {
    feedback_rejection_token: Option<String>,
    diagnostic_socket: Option<std::path::PathBuf>,
    authorization: DiagnosticAuthorization,
    cancellation: ControlCancellation,
    claim: Mutex<ActionClaim>,
    observed_hit: std::sync::atomic::AtomicBool,
    summary_reader: std::sync::OnceLock<StatementSummaryReader>,
    input_freezer: std::sync::OnceLock<StatementInputFreezer>,
    nomination_freezer: std::sync::OnceLock<StatementNominationFreezer>,
    work_holds: std::sync::OnceLock<novarocks_dev_controls::statement_work::StatementWorkHolds>,
    state: Mutex<StatementObservers>,
}
impl std::fmt::Debug for StatementObservationOwner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatementObservationOwner")
            .finish_non_exhaustive()
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ObservationGrant {
    feedback_rejection_token: Option<String>,
    diagnostic_socket: Option<std::path::PathBuf>,
    action: String,
    bearer_secret: String,
}
impl StatementObservationOwner {
    pub fn diagnostic_socket(&self) -> Result<&std::path::Path, String> {
        self.diagnostic_socket
            .as_deref()
            .ok_or_else(|| "statement observation requires a private socket".into())
    }

    pub const DOMAIN: &'static str = "statement-observation";
    pub fn from_grants(grants: Vec<GrantHandle>) -> Result<Option<Arc<Self>>, String> {
        if grants.is_empty() {
            return Ok(None);
        }
        if grants.iter().any(|grant| grant.domain() != Self::DOMAIN) {
            return Err("statement observation received a foreign domain grant".into());
        }
        if grants.len() != 1 {
            return Err("statement observation requires exactly one grant".into());
        }
        let grant = grants.into_iter().next().expect("one grant");
        let parameters: ObservationGrant = serde_json::from_value(grant.parameters().clone())
            .map_err(|_| "statement observation grant is invalid".to_owned())?;
        if parameters.action != "observe" {
            return Err("statement observation action is unsupported".into());
        }
        let authorization = DiagnosticAuthorization::from_secret(Some(&parameters.bearer_secret));
        if !authorization.enabled() {
            return Err("statement observation secret is invalid".into());
        }
        let cancellation = grant.cancellation();
        if !matches!(cancellation.process(), ProcessBinding::Coordinator(_)) {
            return Err("statement observation requires the actual FE process".into());
        }
        let claim = grant
            .claim_once(cancellation.process())
            .map_err(|_| "statement observation claim refused".to_owned())?;
        Ok(Some(Arc::new(Self {
            diagnostic_socket: parameters.diagnostic_socket,
            feedback_rejection_token: parameters.feedback_rejection_token,
            authorization,
            cancellation,
            claim: Mutex::new(claim),
            observed_hit: std::sync::atomic::AtomicBool::new(false),
            input_freezer: std::sync::OnceLock::new(),
            summary_reader: std::sync::OnceLock::new(),
            nomination_freezer: std::sync::OnceLock::new(),
            work_holds: std::sync::OnceLock::new(),
            state: Mutex::new(StatementObservers::default()),
        })))
    }
    pub fn is_active(&self) -> bool {
        self.cancellation.is_active()
    }
    fn active(&self, state: &mut StatementObservers) -> bool {
        if self.cancellation.is_active() {
            true
        } else {
            state.runs.clear();
            false
        }
    }
    pub fn authorize(&self, header: Option<&str>) -> bool {
        let Ok(mut state) = self.state.lock() else {
            return false;
        };
        self.active(&mut state) && self.authorization.authorized(header)
    }
    pub fn arm(&self, request: StatementObservationArmRequest) -> Result<(), String> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "statement observation lock poisoned")?;
        if !self.active(&mut state) {
            return Err("statement observation session is closed".into());
        }
        // Reject malformed, duplicate, full or exhausted journals before a
        // finite domain can preserve an otherwise unaccepted input.
        state.arm(request, None)
    }
    fn input_for_session(
        &self,
        session: SessionToken,
        run_token: &str,
        sql_sha256: [u8; 32],
    ) -> Result<StatementInputNomination, String> {
        let ProcessBinding::Coordinator(process) = self.cancellation.process() else {
            return Err("statement input requires the actual coordinator process".into());
        };
        let input = StatementInputNomination {
            target_session_id: self.cancellation.session_id().into(),
            target_launch_id: self.cancellation.launch_id().into(),
            statement_run_token: run_token.into(),
            coordinator_process_id: process.to_string(),
            session_key: session.key().get(),
            sql_sha256,
        };
        input.validate().map_err(|error| error.to_string())?;
        Ok(input)
    }
    fn freeze_session_input(
        &self,
        session: SessionToken,
        run_token: &str,
        sql_digest: [u8; 32],
    ) -> Result<(), String> {
        let input = self.input_for_session(session, run_token, sql_digest)?;
        self.input_freezer
            .get()
            .ok_or("statement input freezer is not installed")?(&input)
    }

    /// Resolve only the originally armed query. Registration calls this before
    /// returning its SessionToken, so no statement exists when input is frozen.
    pub fn on_client_statement_session_registered(
        &self,
        query: &ClientQueryId,
        session: SessionToken,
    ) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        if !self.active(&mut state) {
            return;
        }
        for (token, run) in &mut state.runs {
            if !matches!(&run.target, ObservationTarget::ClientQuery(target) if target == query)
                || run.session.is_some()
                || run.binding_error.is_some()
            {
                continue;
            }
            match self.freeze_session_input(session, token, run.sql_digest) {
                Ok(()) => run.session = Some(session),
                Err(error) => run.binding_error = Some(error),
            }
        }
    }

    pub fn peek(&self, token: &str) -> Result<StatementObservationResponse, String> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "statement observation lock poisoned".to_owned())?;
        if !self.active(&mut state) {
            return Err("statement observation session is closed".into());
        }
        let mut response = state.response(token)?;
        let run = &state.runs[token];
        let ObservationTarget::ClientQuery(query) = &run.target;
        let query = run.statement.is_some().then(|| query.clone());
        // The query's owners take their own locks. An ID never names another
        // query, so a token armed meanwhile cannot redirect this read.
        drop(state);
        response.summary = query
            .zip(self.summary_reader.get())
            .and_then(|(query, read)| read(&query))
            .map(Into::into);
        Ok(response)
    }
    pub fn drain(&self, token: &str) -> Result<StatementObservationResponse, String> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "statement observation lock poisoned".to_owned())?;
        if !self.active(&mut state) {
            return Err("statement observation session is closed".into());
        }
        state.drain(token)
    }
    pub fn install_work_holds(
        &self,
        holds: novarocks_dev_controls::statement_work::StatementWorkHolds,
    ) -> Result<(), String> {
        self.work_holds
            .set(holds)
            .map_err(|_| "Statement work holds already installed".into())
    }

    pub fn install_summary_reader(&self, reader: StatementSummaryReader) -> Result<(), String> {
        self.summary_reader
            .set(reader)
            .map_err(|_| "statement summary reader was already installed".into())
    }
    pub fn install_input_freezer(&self, freezer: StatementInputFreezer) -> Result<(), String> {
        self.input_freezer
            .set(freezer)
            .map_err(|_| "statement input freezer was already installed".into())
    }
    pub fn install_nomination_freezer(
        &self,
        freezer: StatementNominationFreezer,
    ) -> Result<(), String> {
        self.nomination_freezer
            .set(freezer)
            .map_err(|_| "statement nomination freezer was already installed".to_owned())
    }
    pub fn bind_statement(
        self: &Arc<Self>,
        statement: StatementToken,
        sql: &str,
    ) -> Result<Option<StatementObservationHandle>, String> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "statement observation lock poisoned".to_owned())?;
        if !self.active(&mut state) {
            return Ok(None);
        }
        let Some(mut handle) = state.bind_statement(statement, sql) else {
            return Ok(None);
        };
        let ProcessBinding::Coordinator(process) = self.cancellation.process() else {
            return Err("statement nomination requires the actual coordinator process".into());
        };
        let nomination = novarocks_dev_controls::target_binding::StatementWorkNomination {
            target_session_id: self.cancellation.session_id().to_owned(),
            statement_run_token: handle.run_token.clone(),
            coordinator_process_id: process.to_string(),
            session_key: statement.session().key().get(),
            statement_generation: statement.generation(),
        };
        nomination.validate().map_err(|error| error.to_string())?;
        let input = self.input_for_session(
            statement.session(),
            &handle.run_token,
            Sha256::digest(sql.as_bytes()).into(),
        )?;
        input
            .validate_statement(&nomination)
            .map_err(|error| error.to_string())?;
        // Pure owner-local pins run under the same journal lock as bind, so
        // drain/rearm cannot redirect an unclaimed grant to a later generation.
        if let Some(freezer) = self.nomination_freezer.get() {
            freezer(&input, &nomination)?;
        }
        if let Some(holds) = self.work_holds.get() {
            holds.bind(&input, &nomination)?;
        }
        if !self
            .observed_hit
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            self.claim
                .lock()
                .map_err(|_| "statement observation claim lock poisoned".to_owned())?
                .record_hit()
                .map_err(|error| error.to_string())?;
        }
        handle.owner = Some(Arc::downgrade(self));
        Ok(Some(handle))
    }
    /// Borrow only the existing journal entry named by the complete nomination.
    /// The role's grant and active journal remain the observation authority.
    pub fn observation_for_nomination(
        self: &Arc<Self>,
        nomination: &StatementWorkNomination,
    ) -> Option<StatementObservationHandle> {
        nomination.validate().ok()?;
        let handle = {
            let mut state = self.state.lock().ok()?;
            if !self.active(&mut state) {
                return None;
            }
            let run = state.runs.get(&nomination.statement_run_token)?;
            run.statement?;
            StatementObservationHandle {
                run_token: nomination.statement_run_token.clone(),
                generation: run.generation,
                owner: Some(Arc::downgrade(self)),
            }
        };
        // Observation loss never refuses the original product job. A drain
        // between these locks invalidates this exact journal generation.
        match handle.nomination() {
            Some(expected) if &expected == nomination => Some(handle),
            _ => None,
        }
    }

    pub fn bound_statement(
        self: &Arc<Self>,
        statement: StatementToken,
    ) -> Option<StatementObservationHandle> {
        let mut state = self.state.lock().ok()?;
        if !self.active(&mut state) {
            return None;
        }
        let mut handle = state.bound_statement(statement)?;
        handle.owner = Some(Arc::downgrade(self));
        Some(handle)
    }
    /// Resolve the existing journal generation only after its exact attempt
    /// binding. The returned handle keeps the same weak owner and no grant.
    pub fn observed_memory_queries(&self) -> std::collections::BTreeSet<QueryId> {
        let Ok(mut state) = self.state.lock() else {
            return Default::default();
        };
        if !self.active(&mut state) {
            return Default::default();
        }
        state
            .runs
            .values()
            .filter(|run| run.statement.is_some() && run.binding_error.is_none())
            .filter_map(|run| run.logical_query)
            .collect()
    }

    /// The memory registry may expose an installed computation before
    /// attempt preparation publishes the first QueryExecutionId.
    pub fn memory_probe_statements(&self, participants: &[String]) -> Option<Vec<StatementToken>> {
        let mut state = self.state.lock().ok()?;
        if !self.active(&mut state) {
            return None;
        }
        Some(
            participants
                .iter()
                .filter_map(|token| {
                    state
                        .runs
                        .get(token)
                        .filter(|run| run.binding_error.is_none())?
                        .statement
                })
                .collect(),
        )
    }

    pub fn root_observer_for_execution(
        self: &Arc<Self>,
        execution: QueryExecutionId,
    ) -> Option<StatementObservationHandle> {
        let mut state = self.state.lock().ok()?;
        if !self.active(&mut state) {
            return None;
        }
        let mut handle = state.root_observer_for_execution(execution)?;
        handle.owner = Some(Arc::downgrade(self));
        Some(handle)
    }

    pub fn publish(&self, snapshot: &QueryLifecycleConvergenceSnapshot) {
        if let Ok(mut state) = self.state.lock()
            && self.active(&mut state)
        {
            state.publish(snapshot);
        }
    }
    pub fn close_observation(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.runs.clear();
        }
    }
}
mod usage;
pub use usage::UsageObservation;

impl StatementObservationHandle {
    pub fn selected_work_hold(
        &self,
    ) -> Option<novarocks_dev_controls::statement_work::StatementWorkHold> {
        self.owner
            .as_ref()?
            .upgrade()?
            .work_holds
            .get()?
            .select(&self.nomination()?)
    }

    pub fn nomination(
        &self,
    ) -> Option<novarocks_dev_controls::target_binding::StatementWorkNomination> {
        self.nomination_for_observed_execution(None)
    }

    /// Refine statement evidence through the existing journal's exact binding.
    /// Other logical work and superseded attempts keep executing unobserved.
    pub fn nomination_for_exact_execution(
        &self,
        execution: QueryExecutionId,
    ) -> Option<novarocks_dev_controls::target_binding::StatementWorkNomination> {
        self.nomination_for_observed_execution(Some(execution))
    }

    fn nomination_for_observed_execution(
        &self,
        execution: Option<QueryExecutionId>,
    ) -> Option<novarocks_dev_controls::target_binding::StatementWorkNomination> {
        let owner = self.owner.as_ref()?.upgrade()?;
        let mut state = owner.state.lock().ok()?;
        if !owner.active(&mut state) {
            return None;
        }
        let run = state.run_mut(self)?;
        if execution.is_some_and(|execution| run.execution != Some(execution)) {
            return None;
        }
        let statement = run.statement?;
        let ProcessBinding::Coordinator(process) = owner.cancellation.process() else {
            return None;
        };
        Some(
            novarocks_dev_controls::target_binding::StatementWorkNomination {
                target_session_id: owner.cancellation.session_id().to_owned(),
                statement_run_token: self.run_token.clone(),
                coordinator_process_id: process.to_string(),
                session_key: statement.session().key().get(),
                statement_generation: statement.generation(),
            },
        )
    }

    /// A nomination is observation identity only, never injection authority.
    pub fn statement_target(&self) -> Option<(String, StatementToken)> {
        let owner = self.owner.as_ref()?.upgrade()?;
        let mut state = owner.state.lock().ok()?;
        if !owner.active(&mut state) {
            return None;
        }
        let run = state.run_mut(self)?;
        Some((self.run_token.clone(), run.statement?))
    }
    pub fn publish_root_status(&self, fact: StatementRootStatusObservation) {
        let Some(owner) = self.owner.as_ref().and_then(Weak::upgrade) else {
            return;
        };
        if let Ok(mut state) = owner.state.lock()
            && owner.active(&mut state)
        {
            state.publish_root_status(self, fact);
        }
    }

    /// Called by the original MV Action only after its complete retirement poll.
    /// The root identity is copied from the original status author for this
    /// authenticated statement and exact bound attempt.
    pub fn observe_mv_action_actual_exit(
        &self,
        external_effect: Option<StatementExternalEffectDisposition>,
    ) {
        let Some((query, statement, fact)) = self.exact_installed_root() else {
            return;
        };
        let root = fact.root;
        let execution = root.query_execution_id();
        let external_effect = match external_effect {
            Some(StatementExternalEffectDisposition::KnownCommitted) => "known_committed",
            Some(StatementExternalEffectDisposition::KnownUncommitted) => "known_uncommitted",
            Some(StatementExternalEffectDisposition::CommitUnknown) => "commit_unknown",
            None => "none",
        };
        eprintln!(
            "{} client_query_id={} session_key={} statement_generation={} execution_id={}:{}:{} stage={} task={} backend={} status_version={} external_effect={external_effect}",
            novarocks_observation_markers::MV_ACTION_ACTUAL_EXIT,
            query,
            statement.session().key().get(),
            statement.generation(),
            execution.query_id().high(),
            execution.query_id().low(),
            execution.attempt_id().get(),
            root.stage_id().get(),
            root.task_id().get(),
            root.worker_process_id(),
            fact.status_version.get(),
        );
    }

    fn exact_installed_root(
        &self,
    ) -> Option<(
        ClientQueryId,
        StatementToken,
        StatementRootStatusObservation,
    )> {
        let owner = self.owner.as_ref()?.upgrade()?;
        let mut state = owner.state.lock().ok()?;
        if !owner.active(&mut state) {
            return None;
        }
        let run = state.run_mut(self)?;
        let fact = run.root_status?;
        if run.binding_error.is_some()
            || !fact.installed
            || run.execution != Some(fact.root.query_execution_id())
        {
            return None;
        }
        let ObservationTarget::ClientQuery(query) = &run.target;
        Some((query.clone(), run.statement?, fact))
    }

    pub fn observe_root_delivery(&self, root: TaskIdentity, sequence: u64) {
        if let Some((query, _, fact)) = self.exact_installed_root()
            && fact.root == root
        {
            let execution = root.query_execution_id();
            eprintln!(
                "{} client_query_id={query} execution_id={}:{}:{} backend={} stage={} task={} sequence={sequence}",
                novarocks_observation_markers::COORDINATOR_ROOT_DELIVERED,
                execution.query_id().high(),
                execution.query_id().low(),
                execution.attempt_id().get(),
                root.worker_process_id(),
                root.stage_id().get(),
                root.task_id().get()
            );
        }
    }

    pub fn observe_write_root_segment(
        &self,
        execution: QueryExecutionId,
        sequence: u64,
        bytes: usize,
    ) {
        let Some((query, _, fact)) = self.exact_installed_root() else {
            return;
        };
        let root = fact.root;
        if root.query_execution_id() == execution {
            eprintln!(
                "{} client_query_id={query} execution_id={}:{}:{} backend={} sequence={sequence} bytes={bytes}",
                novarocks_observation_markers::COORDINATOR_WRITE_ROOT_SEGMENT,
                execution.query_id().high(),
                execution.query_id().low(),
                execution.attempt_id().get(),
                root.worker_process_id(),
            );
        }
    }

    pub fn observe_write_fragment_arrival(
        &self,
        execution: QueryExecutionId,
        extent: (u64, usize),
        body: &[u8],
    ) {
        use sha2::{Digest, Sha256};
        let Some((query, _, fact)) = self.exact_installed_root() else {
            return;
        };
        let root = fact.root;
        if root.query_execution_id() == execution {
            let (start, record_bytes) = extent;
            let digest = hex::encode(Sha256::digest(body));
            eprintln!(
                "{} client_query_id={query} execution_id={}:{}:{} backend={} start={start} record_bytes={record_bytes} fragment_bytes={} digest={digest}",
                novarocks_observation_markers::COORDINATOR_WRITE_FRAGMENT_ARRIVED,
                execution.query_id().high(),
                execution.query_id().low(),
                execution.attempt_id().get(),
                root.worker_process_id(),
                body.len(),
            );
        }
    }

    /// Snapshot the already-applied Host observation at the first read call.
    /// An absent or foreign Installed observation remains absent in this fact.
    pub fn observe_first_root_read(
        &self,
        request: &novarocks_execution_types::root_result::RootResultRead,
    ) {
        let root = request.root_task();
        let execution = root.query_execution_id();
        let installed = {
            let Some(owner) = self.owner.as_ref().and_then(Weak::upgrade) else {
                return;
            };
            let Ok(mut state) = owner.state.lock() else {
                return;
            };
            if !owner.active(&mut state) {
                return;
            }
            let Some(run) = state.run_mut(self) else {
                return;
            };
            if run.statement.is_none()
                || run.binding_error.is_some()
                || run.execution != Some(execution)
            {
                return;
            }
            run.root_status
                .filter(|fact| fact.root == root && fact.installed)
                .map(|fact| fact.status_version)
        };
        let installed = installed.map_or_else(|| "none".to_owned(), |v| v.get().to_string());
        let wanted = request
            .wanted()
            .map_or_else(|| "none".to_owned(), |v| v.get().to_string());
        eprintln!(
            "{} execution_id={}:{}:{} stage={} task={} backend={} wanted={} consumed={} installed_status_version={}",
            novarocks_observation_markers::COORDINATOR_ROOT_FIRST_READ,
            execution.query_id().high(),
            execution.query_id().low(),
            execution.attempt_id().get(),
            root.stage_id().get(),
            root.task_id().get(),
            root.worker_process_id(),
            wanted,
            request.consumed(),
            installed,
        );
    }

    pub fn observe_feedback_rejection(&self, task: TaskIdentity, reason: FeedbackRejection) {
        let Some(owner) = self.owner.as_ref().and_then(Weak::upgrade) else {
            return;
        };
        if owner.feedback_rejection_token.as_ref() == Some(&self.run_token)
            && let Ok(mut state) = owner.state.lock()
            && owner.active(&mut state)
            && let Some(run) = state.run_mut(self)
            && run.execution == Some(task.query_execution_id())
        {
            run.rejected_feedback
                .get_or_insert_with(|| RejectedFeedback {
                    publisher: task.worker_process_id().to_string(),
                    reason,
                });
        }
    }

    /// The bound statement copies the original write session's count at settlement.
    pub fn observe_finish_invocations(&self, count: usize) {
        let Some(owner) = self.owner.as_ref().and_then(Weak::upgrade) else {
            return;
        };
        if let Ok(mut state) = owner.state.lock()
            && owner.active(&mut state)
            && let Some(run) = state.run_mut(self)
            && run.statement.is_some()
        {
            run.finish_invocations.get_or_insert(count);
        }
    }

    /// An incomplete plan never publishes a count, including zero.
    pub(crate) fn observe_planned_statistics_requests(&self, count: usize) {
        if let Some(owner) = self.owner.as_ref().and_then(Weak::upgrade)
            && let Ok(mut state) = owner.state.lock()
            && owner.active(&mut state)
            && let Some(run) = state.run_mut(self)
            && run.statement.is_some()
        {
            run.planned_statistics_requests.get_or_insert(count);
        }
    }

    pub fn bind_attempt(&self, execution: QueryExecutionId) {
        let Some(owner) = self.owner.as_ref().and_then(Weak::upgrade) else {
            return;
        };
        if let Ok(mut state) = owner.state.lock()
            && owner.active(&mut state)
        {
            state.bind_attempt(self, execution);
        }
    }
}

/// The credential owner has no collector, observer generation or mutation.
struct DiagnosticAuthorization {
    secret_digest: Option<[u8; 32]>,
}

impl DiagnosticAuthorization {
    fn from_secret(secret: Option<&str>) -> Self {
        Self {
            secret_digest: secret
                .filter(|value| value.len() >= 32)
                .map(|value| Sha256::digest(value.as_bytes()).into()),
        }
    }

    fn enabled(&self) -> bool {
        self.secret_digest.is_some()
    }

    fn authorized(&self, header: Option<&str>) -> bool {
        let Some(secret_digest) = self.secret_digest else {
            return false;
        };
        header
            .and_then(|value| value.strip_prefix("Bearer "))
            .map(|candidate| <[u8; 32]>::from(Sha256::digest(candidate.as_bytes())))
            .is_some_and(|candidate_digest| candidate_digest == secret_digest)
    }
}

#[cfg(novarocks_dev_controls)]
impl novarocks_coordination::runtime::ports::MemoryObserver for StatementObservationOwner {
    fn observe(&self, facts: &novarocks_logical_execution::facts::LogicalFacts<'_>) {
        if self.observed_memory_queries().contains(&facts.identity()) {
            observe_conclusion(facts);
        }
    }
}

use serde_json::{Value, json};
/// Observe the original Core choice once, after withdrawal. A Root request
/// and a missing cluster reason cannot identify the chosen failure.
#[cfg(novarocks_dev_controls)]
fn observe_conclusion(facts: &novarocks_logical_execution::facts::LogicalFacts<'_>) {
    let query = facts.identity();
    let (conclusion, failure) = match facts.conclusion() {
        Some(choice) => (format!("{choice:?}"), facts.failure()),
        None => ("Supervised".to_owned(), facts.supervision_failure()),
    };
    let body = json!({
        "id": [query.high(), query.low()], "generation": facts.actor().get(),
        "conclusion": conclusion,
        "error_kind": failure.map(|error| format!("{:?}", error.kind())),
        "failure": failure.and_then(|error| error.execution_failure()).map(failure_evidence),
    });
    tracing::info!(evidence_hex=%hex::encode(body.to_string()),"{}",novarocks_observation_markers::CLUSTER_MEMORY_CONCLUSION);
}

#[cfg(novarocks_dev_controls)]
fn failure_evidence(input: &novarocks_coordination_types::ExecutionFailureInput) -> Value {
    use novarocks_coordination_types::ExecutionFailureSite;
    use novarocks_execution_types::local_memory::{LocalMemoryLimitFacts, ProcessMemoryLimitFacts};

    let fact = input.fact();
    let reason = if let Some(cluster) = input.cluster_memory_failure() {
        crate::lifecycle_diagnostics::cluster_memory_label(cluster)
    } else if ProcessMemoryLimitFacts::from_failure(fact, input.detail().as_str()).is_some() {
        "process"
    } else if LocalMemoryLimitFacts::from_failure(fact, input.detail().as_str()).is_some() {
        "query"
    } else {
        "other"
    };
    let mut value = json!({
        "reason": reason, "class": format!("{:?}", fact.class()),
        "domain": fact.reason().domain(), "code": fact.reason().code(),
        "scope": fact.resource().and_then(|r| r.constraint_scope).map(|s| format!("{s:?}")),
        "limit": fact.resource().and_then(|r| r.limit),
        "live": fact.resource().and_then(|r| r.live),
    });
    if let ExecutionFailureSite::Task { identity, phase } = input.site() {
        value["task"] = json!({
            "process": identity.worker_process_id().to_string(),
            "attempt": identity.query_execution_id().attempt_id().get(),
            "stage": identity.stage_id().get(), "task": identity.task_id().get(),
            "phase": format!("{phase:?}"),
        });
    }
    value
}

#[cfg(test)]
mod memory_tests {
    use super::*;
    use novarocks_coordination_types::{
        ClusterMemoryFailure, ExecutionFailureInput, ExecutionFailureSite,
    };
    #[test]
    fn cluster_memory_observed_process_failure_requires_original_typed_facts() {
        use novarocks_cluster_types::testkit::worker_process_id;
        use novarocks_execution_types::{
            AttemptId, QueryExecutionId, SafeDetail, StageId, TaskFailurePhase, TaskId,
            TaskIdentity,
            failure::{
                FailureClass, FailureFact, ResourceDimension, ResourceFacts, ResourceScope,
                memory_reason,
            },
        };
        let worker = worker_process_id();
        let identity = TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(3, 5), AttemptId::new(2).unwrap()).unwrap(),
            StageId::new(4).unwrap(),
            TaskId::new(7).unwrap(),
            worker,
        );
        for live in [Some(16), None] {
            let fact = FailureFact::new(
                FailureClass::Resource,
                memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT,
            )
            .with_resource(ResourceFacts {
                request_scope: None,
                constraint_scope: Some(ResourceScope::Process),
                dimension: ResourceDimension::Bytes,
                requested: None,
                required_growth: None,
                limit: Some(16),
                live,
                committed: None,
            });
            let input = ExecutionFailureInput::new(
                fact,
                SafeDetail::truncating("diagnostic only"),
                ExecutionFailureSite::Task {
                    identity,
                    phase: TaskFailurePhase::Execution,
                },
            );
            assert_eq!(input.cluster_memory_failure(), None);
            let projected = failure_evidence(&input);
            assert_eq!(
                projected["reason"],
                if live.is_some() { "process" } else { "other" }
            );
            assert_eq!(
                projected["task"],
                json!({"process": worker.to_string(), "attempt":2,
                "stage":4, "task":7, "phase":"Execution"})
            );
            assert_eq!(projected["live"], json!(live));
        }
        let pressure = ExecutionFailureInput::cluster_memory(ClusterMemoryFailure::Pressure);
        assert_eq!(failure_evidence(&pressure)["reason"], "pressure");
    }
}
#[cfg(test)]
mod authorization_tests {
    use super::*;

    #[test]
    fn unconfigured_and_short_secrets_disable_statement_authorization() {
        for secret in [
            None,
            Some(""),
            Some("short"),
            Some("1234567890123456789012345678901"),
        ] {
            let auth = DiagnosticAuthorization::from_secret(secret);
            assert!(!auth.enabled());
            assert!(!auth.authorized(None));
            assert!(!auth.authorized(Some("Bearer anything")));
        }
        // Preserve the existing byte-length policy, not a Unicode character count.
        assert!(DiagnosticAuthorization::from_secret(Some(&"é".repeat(16))).enabled());
    }

    #[test]
    fn exact_bearer_digest_authorizes_the_unchanged_statement_observer() {
        let secret = "s".repeat(32);
        let auth = DiagnosticAuthorization::from_secret(Some(&secret));
        assert!(auth.enabled());
        assert_eq!(
            auth.secret_digest,
            Some(Sha256::digest(secret.as_bytes()).into())
        );
        for header in [
            None,
            Some("Bearer wrong"),
            Some(secret.as_str()),
            Some("bearer ssssssssssssssssssssssssssssssss"),
            Some("Bearer\tssssssssssssssssssssssssssssssss"),
            Some("Bearer ssssssssssssssssssssssssssssssss "),
        ] {
            assert!(!auth.authorized(header));
        }
        assert!(auth.authorized(Some(&format!("Bearer {secret}"))));
        let mut observers = StatementObservers::default();
        observers
            .arm(
                StatementObservationArmRequest {
                    run_token: "authorized-statement".to_owned(),
                    client_query_id: Some("20261029_120000_00091_abcde".into()),
                    sql_sha256: format!("{:x}", Sha256::digest(b"SELECT 1")),
                },
                SessionToken::new(
                    crate::session_control::ClientSessionKey::new((91_u64 << 32) | 1_u64)
                        .expect("nonzero fixture session"),
                ),
            )
            .expect("the authorized statement owner remains available");
        assert_eq!(
            observers
                .response("authorized-statement")
                .unwrap()
                .run_token,
            "authorized-statement"
        );
        observers.drain("authorized-statement").unwrap();
        assert!(observers.response("authorized-statement").is_err());
    }
}

#[cfg(test)]
mod statement_observation_tests {
    use super::*;
    use crate::lifecycle_diagnostics::{
        RuntimeFilterTerminalRollupSnapshot, RuntimeFilterTerminalRollupUnavailable,
    };
    use novarocks_execution_types::AttemptId;

    fn arm_request(token: &str, connection_id: u32, sql: &str) -> StatementObservationArmRequest {
        StatementObservationArmRequest {
            run_token: token.to_owned(),
            client_query_id: Some(if connection_id == 0 {
                "invalid".into()
            } else {
                format!("20261029_120000_{connection_id:05}_abcde")
            }),
            sql_sha256: format!("{:x}", Sha256::digest(sql.as_bytes())),
        }
    }

    fn statement(connection: u32, epoch: u64, generation: u64) -> StatementToken {
        StatementToken::new(
            SessionToken::new(
                crate::session_control::ClientSessionKey::new(
                    (u64::from(connection) << 32) | epoch,
                )
                .unwrap(),
            ),
            generation,
        )
    }

    pub(super) fn execution(high: i64, low: i64, attempt: u64) -> QueryExecutionId {
        QueryExecutionId::new(QueryId::new(high, low), AttemptId::new(attempt).unwrap()).unwrap()
    }

    fn snapshot(execution_id: QueryExecutionId) -> QueryLifecycleConvergenceSnapshot {
        QueryLifecycleConvergenceSnapshot {
            execution_id,
            primary_error: None,
            failure: None,
            worker_node_executions_converged: false,
            runtime_filter: RuntimeFilterTerminalRollupSnapshot::Unavailable(
                RuntimeFilterTerminalRollupUnavailable::TerminalOutcomesIncomplete,
            ),
        }
    }

    pub(super) fn original_root_fact(
        execution: QueryExecutionId,
        installed: bool,
        version: u64,
    ) -> StatementRootStatusObservation {
        StatementRootStatusObservation {
            root: TaskIdentity::new(
                execution,
                novarocks_execution_types::StageId::new(2).unwrap(),
                novarocks_execution_types::TaskId::new(3).unwrap(),
                novarocks_cluster_types::testkit::worker_process_id(),
            ),
            installed,
            status_version: TaskStatusVersion::new(version).unwrap(),
        }
    }

    #[test]
    fn root_observation_keeps_actual_installed_bit_and_exact_root_version() {
        let mut state = StatementObservers::default();
        let session = statement(7, 9, 12).session();
        state
            .arm(arm_request("selected-root", 7, "SELECT 1"), session)
            .unwrap();
        let handle = state
            .bind_statement(statement(7, 9, 12), "SELECT 1")
            .unwrap();
        let execution = execution(-19, 41, 1);
        state.bind_attempt(&handle, execution);
        let original = original_root_fact(execution, false, 1);
        state.publish_root_status(&handle, original);
        let response = state
            .response("selected-root")
            .unwrap()
            .root_status
            .unwrap();
        assert!(!response.installed);
        assert_eq!(response.status_version, 1);
        assert_eq!(response.execution_id, "-19:41:1");
        assert_eq!(response.stage_id, 2);
        assert_eq!(response.task_id, 3);
        assert_eq!(
            response.worker_process_id,
            original.root.worker_process_id().to_string()
        );
        let installed = StatementRootStatusObservation {
            installed: true,
            ..original
        };
        state.publish_root_status(&handle, installed);
        state.publish_root_status(&handle, original);
        let foreign = original_root_fact(execution, true, 3);
        state.publish_root_status(&handle, foreign);
        let response = state
            .response("selected-root")
            .unwrap()
            .root_status
            .unwrap();
        assert!(response.installed);
        assert_eq!(
            response.status_version, 1,
            "a different full root cannot replace the original"
        );
        let advanced = StatementRootStatusObservation {
            status_version: TaskStatusVersion::new(4).unwrap(),
            ..installed
        };
        state.publish_root_status(&handle, advanced);
        state.publish_root_status(&handle, installed);
        assert_eq!(
            state
                .response("selected-root")
                .unwrap()
                .root_status
                .unwrap()
                .status_version,
            4
        );
    }

    #[test]
    fn root_observation_rejects_previous_attempt_and_drained_generation() {
        let mut state = StatementObservers::default();
        let session = statement(7, 9, 12).session();
        state
            .arm(arm_request("selected-root", 7, "SELECT 1"), session)
            .unwrap();
        let handle = state
            .bind_statement(statement(7, 9, 12), "SELECT 1")
            .unwrap();
        let first = execution(-19, 41, 1);
        state.bind_attempt(&handle, first);
        let old = original_root_fact(first, true, 9);
        state.publish_root_status(&handle, old);
        let next = execution(-19, 41, 2);
        state.bind_attempt(&handle, next);
        assert!(
            state
                .response("selected-root")
                .unwrap()
                .root_status
                .is_none()
        );
        state.publish_root_status(&handle, old);
        assert!(
            state
                .response("selected-root")
                .unwrap()
                .root_status
                .is_none()
        );
        assert!(state.root_observer_for_execution(first).is_none());
        assert!(state.root_observer_for_execution(next).is_some());
        state.drain("selected-root").unwrap();
        state
            .arm(arm_request("selected-root", 7, "SELECT 1"), session)
            .unwrap();
        let replacement = state
            .bind_statement(statement(7, 9, 13), "SELECT 1")
            .unwrap();
        state.bind_attempt(&replacement, next);
        let current = original_root_fact(next, true, 2);
        state.publish_root_status(&handle, current);
        assert!(
            state
                .response("selected-root")
                .unwrap()
                .root_status
                .is_none()
        );
        state.publish_root_status(&replacement, current);
        assert!(
            state
                .response("selected-root")
                .unwrap()
                .root_status
                .unwrap()
                .installed
        );
    }

    #[test]
    fn statement_observation_matches_exact_query_sql_and_statement_owner() {
        let mut state = StatementObservers::default();
        let session_key = (7_u64 << 32) | 9;
        state
            .arm(
                arm_request("selected", 7, "SELECT k FROM t"),
                SessionToken::new(
                    crate::session_control::ClientSessionKey::new(session_key)
                        .expect("nonzero fixture session"),
                ),
            )
            .unwrap();
        assert!(
            state
                .bind_statement(statement(8, 1, 1), "SELECT k FROM t")
                .is_none()
        );
        assert!(
            state
                .bind_statement(statement(7, 1, 1), "SELECT k FROM other")
                .is_none()
        );
        assert!(state.response("selected").unwrap().work_id.is_none());
        assert!(
            state
                .bind_statement(statement(7, 0, 12), "SELECT k FROM t")
                .is_none()
        );
        assert!(
            state
                .bind_statement(statement(7, 9, 0), "SELECT k FROM t")
                .is_none()
        );
        let token = statement(7, 9, 12);
        let handle = state.bind_statement(token, "SELECT k FROM t").unwrap();
        assert!(
            state
                .bind_statement(statement(7, 9, 13), "SELECT k FROM t")
                .is_none()
        );
        assert!(
            state
                .bind_statement(statement(7, 10, 12), "SELECT k FROM t")
                .is_none()
        );
        assert!(state.bound_statement(statement(7, 10, 12)).is_none());
        let exact = execution(-19, 41, 1);
        state.bind_attempt(&handle, exact);
        state.bind_attempt(&handle, execution(-19, 99, 2));
        let response = state.response("selected").unwrap();
        assert_eq!(
            response.work_id,
            Some(format!(
                "client-query:20261029_120000_00007_abcde:{session_key}:12"
            ))
        );
        assert_eq!(response.logical_execution_id.as_deref(), Some("-19:41"));
        assert_eq!(response.execution_id.as_deref(), Some("-19:41:1"));
        assert_eq!(
            response.query_process_namespace.as_deref(),
            Some("0xffffffffffffffed")
        );
        assert_eq!(response.query_local_sequence, Some(41));
        assert_eq!(response.attempt_id, Some(1));
    }

    #[test]
    fn statement_observation_ignores_late_previous_query_and_old_attempt_snapshots() {
        let mut state = StatementObservers::default();
        state
            .arm(
                arm_request("selected", 7, "SELECT k FROM t"),
                SessionToken::new(
                    crate::session_control::ClientSessionKey::new((7_u64 << 32) | 9_u64)
                        .expect("nonzero fixture session"),
                ),
            )
            .unwrap();
        let previous = execution(-19, 40, 1);
        state.publish(&snapshot(previous));
        let handle = state
            .bind_statement(statement(7, 9, 12), "SELECT k FROM t")
            .unwrap();
        let first = execution(-19, 41, 1);
        state.bind_attempt(&handle, first);
        state.publish(&snapshot(previous));
        assert!(state.response("selected").unwrap().snapshot.is_none());
        state.publish(&snapshot(first));
        state.bind_attempt(&handle, first);
        assert!(state.response("selected").unwrap().snapshot.is_some());
        let replacement = execution(-19, 41, 2);
        state.bind_attempt(&handle, replacement);
        assert!(state.response("selected").unwrap().snapshot.is_none());
        state.bind_attempt(&handle, first);
        state.publish(&snapshot(first));
        state.publish(&snapshot(execution(19, 41, 2)));
        assert!(state.response("selected").unwrap().snapshot.is_none());
        state.publish(&snapshot(replacement));
        let response = state.response("selected").unwrap();
        assert_eq!(response.execution_id.as_deref(), Some("-19:41:2"));
        let snapshot = response.snapshot.unwrap();
        assert_eq!(snapshot.execution_id, replacement);
        let attribution = replacement.query_id().process_attribution().unwrap();
        assert_eq!(
            attribution.namespace().to_string(),
            response.query_process_namespace.unwrap()
        );
        assert_eq!(
            attribution.sequence().get(),
            response.query_local_sequence.unwrap()
        );
        assert_eq!(replacement.attempt_id().get(), response.attempt_id.unwrap());
    }

    #[test]
    fn statement_observation_parallel_tokens_are_bounded_and_drain_invalidates_handles() {
        let mut state = StatementObservers::default();
        assert!(
            state
                .arm(
                    arm_request("zero", 0, "SELECT 1"),
                    SessionToken::new(
                        crate::session_control::ClientSessionKey::new(1_u64)
                            .expect("nonzero fixture session")
                    )
                )
                .is_err()
        );
        for connection in 1..=MAX_STATEMENT_OBSERVERS as u32 {
            state
                .arm(
                    arm_request(&format!("run-{connection}"), connection, "SELECT 1"),
                    SessionToken::new(
                        crate::session_control::ClientSessionKey::new(
                            (u64::from(connection) << 32) | 1,
                        )
                        .unwrap(),
                    ),
                )
                .unwrap();
        }
        assert!(
            state
                .arm(
                    arm_request("run-1", 100, "SELECT 1"),
                    SessionToken::new(
                        crate::session_control::ClientSessionKey::new((100_u64 << 32) | 1_u64)
                            .expect("nonzero fixture session")
                    )
                )
                .is_err()
        );
        assert!(
            state
                .arm(
                    arm_request("another", 1, "SELECT 1"),
                    SessionToken::new(
                        crate::session_control::ClientSessionKey::new((1_u64 << 32) | 1_u64)
                            .expect("nonzero fixture session")
                    )
                )
                .is_err()
        );
        assert!(
            state
                .arm(
                    arm_request("overflow", 100, "SELECT 1"),
                    SessionToken::new(
                        crate::session_control::ClientSessionKey::new((100_u64 << 32) | 1_u64)
                            .expect("nonzero fixture session")
                    )
                )
                .is_err()
        );
        let a = state
            .bind_statement(statement(1, 1, 1), "SELECT 1")
            .unwrap();
        let b = state
            .bind_statement(statement(2, 1, 1), "SELECT 1")
            .unwrap();
        state.bind_attempt(&a, execution(5, 41, 1));
        state.bind_attempt(&b, execution(5, 42, 1));
        state.publish(&snapshot(execution(5, 42, 1)));
        assert!(state.response("run-1").unwrap().snapshot.is_none());
        assert!(state.response("run-2").unwrap().snapshot.is_some());
        state.drain("run-1").unwrap();
        assert!(state.response("run-1").is_err());
        state
            .arm(
                arm_request("run-1", 1, "SELECT 1"),
                SessionToken::new(
                    crate::session_control::ClientSessionKey::new((1_u64 << 32) | 1_u64)
                        .expect("nonzero fixture session"),
                ),
            )
            .unwrap();
        state.bind_attempt(&a, execution(5, 43, 2));
        state.publish(&snapshot(execution(5, 41, 1)));
        assert!(state.response("run-1").unwrap().work_id.is_none());
        assert!(state.response("run-1").unwrap().execution_id.is_none());
        assert!(state.response("run-1").unwrap().snapshot.is_none());
        assert_eq!(state.runs.len(), MAX_STATEMENT_OBSERVERS);
        state.next_generation = u64::MAX;
        state.drain("run-1").unwrap();
        assert!(
            state
                .arm(
                    arm_request("exhausted", 1, "SELECT 1"),
                    SessionToken::new(
                        crate::session_control::ClientSessionKey::new((1_u64 << 32) | 1_u64)
                            .expect("nonzero fixture session")
                    )
                )
                .is_err()
        );
    }
}

#[cfg(all(test, unix))]
mod session_owner_tests {
    use super::*;
    use novarocks_dev_controls::liveness::{PreparedRoleSession, RunnerSession};
    use novarocks_dev_controls::session::{
        DECLARATION_VERSION, DomainGrant, SessionDeclaration, SessionRole,
    };
    use std::os::unix::fs::DirBuilderExt;

    #[test]
    fn explicit_observer_session_end_invalidates_generation_and_releases_journal() {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let root = std::path::PathBuf::from(format!(
            "/tmp/g2diag-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&root)
            .unwrap();
        let mut declaration = SessionDeclaration {
            schema_version: DECLARATION_VERSION,
            session_id: "diag-session".into(),
            launch_id: "diag-launch".into(),
            role: SessionRole::Coordinator,
            lifetime_millis: 10_000,
            liveness_socket: root.join("live.sock"),
            handshake_secret: "abcdefghijklmnopqrstuvwxyz0123456789".into(),
            domain_grants: vec![DomainGrant {
                domain: StatementObservationOwner::DOMAIN.into(),
                grant_id: "observe".into(),
                parameters: serde_json::json!({"action":"observe","bearer_secret":"abcdefghijklmnopqrstuvwxyz0123456789"}),
            }],
        };
        let mut foreign = declaration.domain_grants[0].clone();
        foreign.domain = "foreign-domain".into();
        foreign.grant_id = "foreign-grant".into();
        declaration.domain_grants.push(foreign);
        let path = root.join("declaration.json");
        declaration.write_private(&path).unwrap();
        let prepared =
            PreparedRoleSession::read_and_claim(&path, SessionRole::Coordinator).unwrap();
        let mut runner = RunnerSession::start(declaration).unwrap();
        let mut role = prepared
            .bind(ProcessBinding::Coordinator(
                novarocks_cluster_types::testkit::coordinator_process_id(),
            ))
            .unwrap();
        assert!(
            StatementObservationOwner::from_grants(role.scope().grants_for("foreign-domain"))
                .is_err()
        );
        let owner = StatementObservationOwner::from_grants(
            role.scope().grants_for(StatementObservationOwner::DOMAIN),
        )
        .unwrap()
        .unwrap();
        let control = Arc::new(crate::query_control::QueryApplicationControl::default());
        let service = crate::session_control::QueryControlService::new(control.clone());
        let weak = Arc::downgrade(&owner);
        control
            .install_client_statement_observer(Arc::new(move |query, session| {
                if let Some(owner) = weak.upgrade() {
                    owner.on_client_statement_session_registered(query, session);
                }
            }))
            .unwrap();
        let query = service.mint_client_query_id();
        owner.install_input_freezer(Arc::new(|_| Ok(()))).unwrap();
        owner
            .install_nomination_freezer(Arc::new(|_, _| Ok(())))
            .unwrap();
        assert!(!owner.authorize(Some("Bearer wrong")));
        owner
            .arm(StatementObservationArmRequest {
                run_token: "one".into(),
                client_query_id: Some(query.to_string()),
                sql_sha256: format!("{:x}", Sha256::digest(b"SELECT 1")),
            })
            .unwrap();
        let session = service
            .register_session(crate::session_control::SessionIdentity::client_statement(
                query,
                crate::identity::StatementIdentity::declared("observer-test").unwrap(),
            ))
            .unwrap();
        let mut actual = service.begin_statement(session.token()).unwrap();
        let token = actual.token();
        let handle = owner.bind_statement(token, "SELECT 1").unwrap().unwrap();
        assert_eq!(handle.statement_target(), Some(("one".into(), token)));
        assert!(
            StatementObservationOwner::from_grants(
                role.scope().grants_for(StatementObservationOwner::DOMAIN)
            )
            .is_err()
        );
        let nomination = handle.nomination().unwrap();
        assert!(owner.observation_for_nomination(&nomination).is_some());
        role.close_and_join().unwrap();
        assert!(owner.observation_for_nomination(&nomination).is_none());
        assert!(handle.statement_target().is_none());
        assert!(owner.peek("one").is_err());
        assert!(!owner.authorize(Some("Bearer abcdefghijklmnopqrstuvwxyz0123456789")));
        assert!(owner.state.lock().unwrap().runs.is_empty());
        actual.finish();
        drop(session);
        runner.end_and_join().unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }
    struct ObserverFixture {
        root: std::path::PathBuf,
        owner: Arc<StatementObservationOwner>,
        service: crate::session_control::QueryControlService,
        role: novarocks_dev_controls::liveness::RoleSessionOwner,
        runner: RunnerSession,
        control: Arc<crate::query_control::QueryApplicationControl>,
    }
    impl ObserverFixture {
        fn new() -> Self {
            Self::with_input_freezer(Arc::new(|_| Ok(())))
        }
        fn with_input_freezer(freezer: StatementInputFreezer) -> Self {
            Self::with_grant(freezer, None)
        }
        fn with_grant(freezer: StatementInputFreezer, feedback_token: Option<&str>) -> Self {
            let root = std::path::PathBuf::from("/tmp")
                .join(format!("g2observe-{}", uuid::Uuid::now_v7()));
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(&root)
                .unwrap();
            let declaration = SessionDeclaration {
                schema_version: DECLARATION_VERSION,
                session_id: "observer-only".into(),
                launch_id: "observer-only-launch".into(),
                role: SessionRole::Coordinator,
                lifetime_millis: 10_000,
                liveness_socket: root.join("live.sock"),
                handshake_secret: "abcdefghijklmnopqrstuvwxyz0123456789".into(),
                domain_grants: vec![DomainGrant {
                    domain: StatementObservationOwner::DOMAIN.into(),
                    grant_id: "observe".into(),
                    parameters: serde_json::json!({"action":"observe","bearer_secret":"abcdefghijklmnopqrstuvwxyz0123456789","feedback_rejection_token":feedback_token}),
                }],
            };
            let path = root.join("declaration.json");
            declaration.write_private(&path).unwrap();
            let prepared =
                PreparedRoleSession::read_and_claim(&path, SessionRole::Coordinator).unwrap();
            let runner = RunnerSession::start(declaration).unwrap();
            let role = prepared
                .bind(ProcessBinding::Coordinator(
                    novarocks_cluster_types::testkit::coordinator_process_id(),
                ))
                .unwrap();
            let owner = StatementObservationOwner::from_grants(
                role.scope().grants_for(StatementObservationOwner::DOMAIN),
            )
            .unwrap()
            .unwrap();
            let control = Arc::new(crate::query_control::QueryApplicationControl::default());
            let service = crate::session_control::QueryControlService::new(control.clone());
            let observer = Arc::downgrade(&owner);
            control
                .install_client_statement_observer(Arc::new(move |query, session| {
                    if let Some(observer) = observer.upgrade() {
                        observer.on_client_statement_session_registered(query, session);
                    }
                }))
                .unwrap();
            owner.install_input_freezer(freezer).unwrap();
            owner
                .install_nomination_freezer(Arc::new(|_, _| Ok(())))
                .unwrap();
            Self {
                root,
                owner,
                service,
                role,
                runner,
                control,
            }
        }
        fn session(&self, query: &ClientQueryId) -> crate::session_control::QuerySessionLease {
            self.service
                .register_session(crate::session_control::SessionIdentity::client_statement(
                    query.clone(),
                    crate::identity::StatementIdentity::declared("observer-only").unwrap(),
                ))
                .unwrap()
        }
        fn arm_session(&self, token: &str, sql: &str) -> crate::session_control::QuerySessionLease {
            let query = self.service.mint_client_query_id();
            self.owner.arm(client_arm(token, &query, sql)).unwrap();
            self.session(&query)
        }
    }
    impl Drop for ObserverFixture {
        fn drop(&mut self) {
            self.role.close_and_join().unwrap();
            self.runner.end_and_join().unwrap();
            std::fs::remove_dir_all(&self.root).unwrap();
        }
    }

    fn client_arm(token: &str, query: &ClientQueryId, sql: &str) -> StatementObservationArmRequest {
        StatementObservationArmRequest {
            run_token: token.into(),
            client_query_id: Some(query.to_string()),
            sql_sha256: format!("{:x}", Sha256::digest(sql.as_bytes())),
        }
    }

    #[test]
    fn client_query_arm_resolves_and_freezes_input_before_statement_registration() {
        let frozen = Arc::new(Mutex::new(Vec::new()));
        let inputs = frozen.clone();
        let fixture = ObserverFixture::with_input_freezer(Arc::new(move |input| {
            inputs.lock().unwrap().push(input.clone());
            Ok(())
        }));
        let query = fixture.service.mint_client_query_id();
        assert!(
            fixture
                .owner
                .arm(client_arm("invalid token", &query, "SELECT 1"))
                .is_err()
        );
        fixture
            .owner
            .arm(client_arm("client-selected", &query, "SELECT 1"))
            .unwrap();
        assert!(frozen.lock().unwrap().is_empty());
        assert!(
            fixture
                .owner
                .peek("client-selected")
                .unwrap()
                .work_id
                .is_none()
        );
        assert!(
            fixture
                .owner
                .arm(client_arm("other-token", &query, "SELECT 1"))
                .is_err()
        );
        let unrelated = fixture
            .service
            .register_session(crate::session_control::SessionIdentity::client_statement(
                fixture.service.mint_client_query_id(),
                crate::identity::StatementIdentity::declared("observer-only").unwrap(),
            ))
            .unwrap();
        assert!(frozen.lock().unwrap().is_empty());
        drop(unrelated);
        let lease = fixture
            .service
            .register_session(crate::session_control::SessionIdentity::client_statement(
                query.clone(),
                crate::identity::StatementIdentity::declared("observer-only").unwrap(),
            ))
            .unwrap();
        let inputs = frozen.lock().unwrap();
        assert_eq!(inputs.len(), 1);
        assert_eq!(inputs[0].session_key, lease.token().key().get());
        assert_eq!(
            inputs[0].sql_sha256,
            <[u8; 32]>::from(Sha256::digest(b"SELECT 1"))
        );
        drop(inputs);
        let mut statement = fixture.service.begin_statement(lease.token()).unwrap();
        assert!(
            fixture
                .owner
                .bind_statement(statement.token(), "SELECT 2")
                .unwrap()
                .is_none()
        );
        let handle = fixture
            .owner
            .bind_statement(statement.token(), "SELECT 1")
            .unwrap()
            .unwrap();
        assert_eq!(
            handle.nomination().unwrap().session_key,
            lease.token().key().get()
        );
        assert_eq!(
            fixture
                .owner
                .peek("client-selected")
                .unwrap()
                .work_id
                .unwrap(),
            format!(
                "client-query:{}:{}:{}",
                query,
                lease.token().key().get(),
                statement.token().generation()
            )
        );
        statement.finish();
        fixture.owner.drain("client-selected").unwrap();
    }

    #[test]
    fn a_peek_reads_the_summary_of_its_own_bound_query_outside_the_journal() {
        use crate::query_control::{ClientQueryStart, ClientQueryTime};
        let fixture = ObserverFixture::with_input_freezer(Arc::new(|_| Ok(())));
        let queries = Arc::downgrade(&fixture.control);
        let owner = Arc::downgrade(&fixture.owner);
        fixture
            .owner
            .install_summary_reader(Arc::new(move |query| {
                // The journal is free while the query's owners are read.
                owner.upgrade().unwrap().observed_memory_queries();
                queries.upgrade()?.observe_original_client_query(query)
            }))
            .unwrap();
        let user = || crate::identity::StatementIdentity::declared("observer-only").unwrap();
        let time = ClientQueryTime::now();
        let query = fixture.service.mint_client_query_id();
        fixture
            .owner
            .arm(client_arm("summary", &query, "SELECT 1"))
            .unwrap();
        let registration = fixture
            .service
            .register_client_query(query.clone(), user(), Default::default(), None, time)
            .unwrap();
        assert!(fixture.owner.peek("summary").unwrap().summary.is_none());
        let ClientQueryStart::Claimed(claim) =
            fixture.service.claim_client_query(&registration, time)
        else {
            panic!("a new query has one claim")
        };
        let lease = fixture
            .service
            .register_claimed_session(
                crate::session_control::SessionIdentity::client_statement(query.clone(), user()),
                claim,
            )
            .unwrap();
        let workload = crate::cancellation::deadlines::StatementService::new(
            novarocks_query_admission::AdmissionConfig::default(),
            std::task::Waker::wake,
        )
        .unwrap();
        workload.admission.open();
        let statement = fixture
            .service
            .begin_governed_query_statement(lease.token(), &workload, None, None, None)
            .unwrap();
        fixture
            .owner
            .bind_statement(statement.token(), "SELECT 1")
            .unwrap()
            .unwrap();
        let usage = crate::statement_usage::UsageSums {
            processed_rows: 7,
            network_input_bytes: 5,
            blocked_drivers: 1,
            unfinished_tasks: 1,
            fully_blocked_tasks: 1,
            ..Default::default()
        };
        statement.decision().usage_writer().apply(&usage, true);
        let summary = fixture.owner.peek("summary").unwrap().summary.unwrap();
        assert_eq!(summary.state, "RUNNING");
        assert_eq!(
            (summary.processed_rows, summary.network_input_bytes),
            (7, 5)
        );
        assert!(summary.fully_blocked && summary.blocked_drivers == 1);
        assert!(fixture.owner.drain("summary").unwrap().summary.is_none());
        assert!(fixture.owner.peek("summary").is_err());
    }

    #[test]
    fn client_query_input_freezer_failure_is_observation_failure_not_product_rejection() {
        let fixture =
            ObserverFixture::with_input_freezer(Arc::new(|_| Err("input freeze refused".into())));
        let query = fixture.service.mint_client_query_id();
        fixture
            .owner
            .arm(client_arm("selected", &query, "SELECT 1"))
            .unwrap();
        let lease = fixture
            .service
            .register_session(crate::session_control::SessionIdentity::client_statement(
                query,
                crate::identity::StatementIdentity::declared("observer-only").unwrap(),
            ))
            .unwrap();
        let mut statement = fixture.service.begin_statement(lease.token()).unwrap();
        assert!(
            fixture
                .owner
                .bind_statement(statement.token(), "SELECT 1")
                .unwrap()
                .is_none()
        );
        assert!(
            fixture
                .owner
                .peek("selected")
                .unwrap_err()
                .contains("input freeze refused")
        );
        statement.finish();
    }

    #[test]
    fn arm_request_requires_exactly_one_valid_external_target() {
        let sha = format!("{:x}", Sha256::digest(b"SELECT 1"));
        for value in [
            serde_json::json!({"run_token":"s","sql_sha256":sha}),
            serde_json::json!({"run_token":"s","sql_sha256":sha,"client_query_id":"wrong"}),
        ] {
            let request: StatementObservationArmRequest = serde_json::from_value(value).unwrap();
            assert!(request.target().is_err());
        }
        for null_target in [
            serde_json::json!({"run_token":"s","sql_sha256":sha,"connection_id":null}),
            serde_json::json!({"run_token":"s","sql_sha256":sha,"client_query_id":null}),
        ] {
            assert!(serde_json::from_value::<StatementObservationArmRequest>(null_target).is_err());
        }
        assert!(
            serde_json::from_value::<StatementObservationArmRequest>(serde_json::json!({
                "run_token":"s","sql_sha256":sha,"connection_id":7,"extra":true
            }))
            .is_err()
        );
        assert!(
            serde_json::from_value::<StatementObservationArmRequest>(serde_json::json!({
                "run_token":"s","sql_sha256":sha,"client_query_id":"20261029_120000_00001_abcde"
            }))
            .unwrap()
            .target()
            .is_ok()
        );
    }

    #[test]
    fn cluster_memory_probe_uses_the_original_statement_before_attempt_binding() {
        let fixture = ObserverFixture::new();
        let session = fixture.arm_session("selected", "SELECT 1");
        let mut statement = fixture.service.begin_statement(session.token()).unwrap();
        let participants = ["selected".to_owned()];
        let owner = &fixture.owner;
        assert!(
            owner
                .memory_probe_statements(&participants)
                .unwrap()
                .is_empty()
        );
        let _handle = owner
            .bind_statement(statement.token(), "SELECT 1")
            .unwrap()
            .unwrap();
        assert!(owner.observed_memory_queries().is_empty());
        assert_eq!(
            owner.memory_probe_statements(&participants).unwrap(),
            [statement.token()]
        );
        assert!(
            owner
                .memory_probe_statements(&["unrelated".to_owned()])
                .unwrap()
                .is_empty()
        );
        statement.finish();
        owner.drain("selected").unwrap();
        assert!(
            owner
                .memory_probe_statements(&participants)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn finite_statement_nomination_only_projects_its_existing_exact_query_binding() {
        let execution = |low, attempt| {
            QueryExecutionId::new(
                QueryId::new(-19, low),
                novarocks_execution_types::AttemptId::new(attempt).unwrap(),
            )
            .unwrap()
        };
        let snapshot = |execution_id| {
            use crate::lifecycle_diagnostics::{
                RuntimeFilterTerminalRollupSnapshot, RuntimeFilterTerminalRollupUnavailable,
            };
            QueryLifecycleConvergenceSnapshot {
                execution_id,
                primary_error: None,
                failure: None,
                worker_node_executions_converged: false,
                runtime_filter: RuntimeFilterTerminalRollupSnapshot::Unavailable(
                    RuntimeFilterTerminalRollupUnavailable::TerminalOutcomesIncomplete,
                ),
            }
        };
        let fixture = ObserverFixture::new();
        let session = fixture.arm_session("cohorts", "CALL rewrite()");
        let mut statement = fixture.service.begin_statement(session.token()).unwrap();
        let statement_token = statement.token();
        assert!(fixture.owner.bound_statement(statement_token).is_none());
        let handle = fixture
            .owner
            .bind_statement(statement.token(), "CALL rewrite()")
            .unwrap()
            .unwrap();
        let nomination = handle.nomination().unwrap();
        // The command consumer only borrows the already bound original handle.
        let command_handle = fixture.owner.bound_statement(statement_token).unwrap();
        assert_eq!(command_handle.nomination(), Some(nomination.clone()));
        // Explicitly submitted background work may bind after SQL returns.
        // Only the finite observation owner and exact journal grant evidence.
        statement.finish();
        let first = execution(41, 1);
        let other_cohort = execution(42, 1);
        let replacement = execution(41, 2);
        assert!(handle.nomination_for_exact_execution(first).is_none());
        command_handle.bind_attempt(first);
        assert_eq!(
            handle.nomination_for_exact_execution(first),
            Some(nomination.clone())
        );
        fixture.owner.publish(&snapshot(first));
        handle.bind_attempt(first);
        assert_eq!(
            handle.nomination_for_exact_execution(first),
            Some(nomination.clone())
        );
        assert!(fixture.owner.peek("cohorts").unwrap().snapshot.is_some());
        handle.bind_attempt(other_cohort);
        assert!(
            handle
                .nomination_for_exact_execution(other_cohort)
                .is_none()
        );
        assert!(
            handle
                .nomination_for_exact_execution(other_cohort)
                .is_none()
        );
        assert_eq!(
            handle.nomination_for_exact_execution(first),
            Some(nomination.clone())
        );
        assert_eq!(
            fixture
                .owner
                .peek("cohorts")
                .unwrap()
                .execution_id
                .as_deref(),
            Some("-19:41:1")
        );
        handle.bind_attempt(replacement);
        assert_eq!(
            handle.nomination_for_exact_execution(replacement),
            Some(nomination.clone())
        );
        assert!(fixture.owner.peek("cohorts").unwrap().snapshot.is_none());
        handle.bind_attempt(first);
        assert!(handle.nomination_for_exact_execution(first).is_none());
        assert!(handle.nomination_for_exact_execution(first).is_none());
        assert_eq!(
            handle.nomination_for_exact_execution(replacement),
            Some(nomination.clone())
        );
        fixture.owner.publish(&snapshot(replacement));
        handle.bind_attempt(replacement);
        assert_eq!(
            handle.nomination_for_exact_execution(replacement),
            Some(nomination.clone())
        );
        assert!(fixture.owner.peek("cohorts").unwrap().snapshot.is_some());
        // Exact execution refinement leaves the parent nomination available.
        assert_eq!(handle.nomination(), Some(nomination));
        fixture.owner.drain("cohorts").unwrap();
        assert!(fixture.owner.bound_statement(statement_token).is_none());
        assert!(
            command_handle
                .nomination_for_exact_execution(replacement)
                .is_none()
        );
        assert!(handle.nomination_for_exact_execution(replacement).is_none());
    }

    #[test]
    fn nominated_observer_requires_the_same_complete_active_journal_entry() {
        let fixture = ObserverFixture::new();
        let session = fixture.arm_session("stats", "ANALYZE t");
        let mut statement = fixture.service.begin_statement(session.token()).unwrap();
        assert!(
            fixture
                .owner
                .observation_for_nomination(&StatementWorkNomination {
                    target_session_id: fixture.owner.cancellation.session_id().to_owned(),
                    statement_run_token: "stats".into(),
                    coordinator_process_id: match fixture.owner.cancellation.process() {
                        ProcessBinding::Coordinator(process) => process.to_string(),
                        _ => unreachable!(),
                    },
                    session_key: statement.token().session().key().get(),
                    statement_generation: statement.token().generation(),
                })
                .is_none(),
            "an armed but unbound run grants no observation"
        );
        let original = fixture
            .owner
            .bind_statement(statement.token(), "ANALYZE t")
            .unwrap()
            .unwrap();
        let nomination = original.nomination().unwrap();
        statement.finish();
        let resolved = fixture
            .owner
            .observation_for_nomination(&nomination)
            .unwrap();
        assert_eq!(resolved.generation, original.generation);
        assert!(Weak::ptr_eq(
            resolved.owner.as_ref().unwrap(),
            original.owner.as_ref().unwrap()
        ));
        for field in 0..4 {
            let mut foreign = nomination.clone();
            match field {
                0 => foreign.target_session_id.push_str("-foreign"),
                1 => {
                    foreign.coordinator_process_id =
                        novarocks_cluster_types::testkit::coordinator_process_id().to_string()
                }
                2 => foreign.session_key += 1,
                3 => foreign.statement_generation += 1,
                _ => unreachable!(),
            }
            assert!(
                fixture.owner.observation_for_nomination(&foreign).is_none(),
                "foreign field {field}"
            );
        }
        let mut missing = nomination.clone();
        missing.statement_run_token = "other-run".into();
        assert!(fixture.owner.observation_for_nomination(&missing).is_none());
        fixture.owner.drain("stats").unwrap();
        assert!(
            fixture
                .owner
                .observation_for_nomination(&nomination)
                .is_none()
        );
        assert!(resolved.nomination().is_none());
        let replacement_session = fixture.arm_session("stats", "ANALYZE t");
        let mut replacement = fixture
            .service
            .begin_statement(replacement_session.token())
            .unwrap();
        let next = fixture
            .owner
            .bind_statement(replacement.token(), "ANALYZE t")
            .unwrap()
            .unwrap();
        assert!(
            fixture
                .owner
                .observation_for_nomination(&nomination)
                .is_none()
        );
        assert!(
            fixture
                .owner
                .observation_for_nomination(&next.nomination().unwrap())
                .is_some()
        );
        assert!(
            resolved.nomination().is_none(),
            "rearming cannot revive the old journal generation"
        );
        replacement.finish();
    }

    #[test]
    fn runtime_filter_rejection_requires_the_selected_token_and_current_execution() {
        use super::statement_observation_tests::{execution, original_root_fact};
        let fixture = ObserverFixture::with_grant(Arc::new(|_| Ok(())), Some("selected"));
        for token in ["unselected", "selected"] {
            let session = fixture.arm_session(token, "SELECT 1");
            let mut statement = fixture.service.begin_statement(session.token()).unwrap();
            let handle = fixture
                .owner
                .bind_statement(statement.token(), "SELECT 1")
                .unwrap()
                .unwrap();
            let original = execution(17, 23, 1);
            let next = execution(17, 23, 2);
            handle.bind_attempt(original);
            let task = original_root_fact(original, true, 1).root;
            handle.observe_feedback_rejection(
                original_root_fact(next, true, 1).root,
                FeedbackRejection::ForeignAttempt,
            );
            assert!(
                fixture
                    .owner
                    .peek(token)
                    .unwrap()
                    .rejected_feedback
                    .is_none()
            );
            handle.observe_feedback_rejection(task, FeedbackRejection::ContractDigest);
            handle.observe_feedback_rejection(task, FeedbackRejection::ForeignAttempt);
            assert_eq!(
                fixture.owner.peek(token).unwrap().rejected_feedback,
                (token == "selected").then(|| RejectedFeedback {
                    publisher: task.worker_process_id().to_string(),
                    reason: FeedbackRejection::ContractDigest
                })
            );
            handle.bind_attempt(next);
            handle.observe_feedback_rejection(task, FeedbackRejection::ForeignAttempt);
            statement.finish();
            assert!(
                fixture
                    .owner
                    .drain(token)
                    .unwrap()
                    .rejected_feedback
                    .is_none()
            );
        }
    }

    #[test]
    fn observer_only_same_token_can_drain_and_reuse_with_actual_replacement_session() {
        let fixture = ObserverFixture::new();
        let original = fixture.arm_session("reused", "SELECT 1");
        assert!(
            !fixture
                .role
                .scope()
                .observations()
                .iter()
                .any(|event| event.event == "hit")
        );
        let original_session = original.token();
        let mut first = fixture.service.begin_statement(original_session).unwrap();
        let old_handle = fixture
            .owner
            .bind_statement(first.token(), "SELECT 1")
            .unwrap()
            .unwrap();
        assert_eq!(
            fixture.owner.peek("reused").unwrap().finish_invocations,
            None
        );
        old_handle.observe_finish_invocations(0);
        assert_eq!(
            fixture
                .owner
                .peek("reused")
                .unwrap()
                .planned_statistics_requests,
            None
        );
        old_handle.observe_planned_statistics_requests(0);
        assert_eq!(
            fixture
                .owner
                .peek("reused")
                .unwrap()
                .planned_statistics_requests,
            Some(0)
        );
        first.finish();
        assert_eq!(
            fixture.owner.drain("reused").unwrap().finish_invocations,
            Some(0)
        );
        assert!(old_handle.statement_target().is_none());
        drop(original);
        let replacement = fixture.arm_session("reused", "SELECT 2");
        let mut next = fixture
            .service
            .begin_statement(replacement.token())
            .unwrap();
        let new_handle = fixture
            .owner
            .bind_statement(next.token(), "SELECT 2")
            .unwrap()
            .unwrap();
        assert_eq!(
            new_handle.statement_target(),
            Some(("reused".into(), next.token()))
        );
        assert_ne!(next.token().session(), original_session);
        old_handle.observe_finish_invocations(0);
        old_handle.observe_planned_statistics_requests(0);
        assert_eq!(
            fixture
                .owner
                .peek("reused")
                .unwrap()
                .planned_statistics_requests,
            None
        );
        new_handle.observe_planned_statistics_requests(2);
        assert_eq!(
            fixture
                .owner
                .peek("reused")
                .unwrap()
                .planned_statistics_requests,
            Some(2)
        );
        assert_eq!(
            fixture.owner.peek("reused").unwrap().finish_invocations,
            None
        );
        new_handle.observe_finish_invocations(1);
        next.finish();
        assert_eq!(
            fixture.owner.drain("reused").unwrap().finish_invocations,
            Some(1)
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
        drop(replacement);
    }

    #[test]
    fn arm_preflight_refuses_invalid_duplicate_full_and_exhausted_before_input_freezer() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let fixture = ObserverFixture::with_input_freezer(Arc::new(move |_| {
            counter.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }));
        let mut sessions = Vec::new();
        let queries: Vec<_> = (0..MAX_STATEMENT_OBSERVERS)
            .map(|_| fixture.service.mint_client_query_id())
            .collect();
        let mut invalid = client_arm("bad", &queries[0], "SELECT 1");
        invalid.sql_sha256 = "bad".into();
        assert!(fixture.owner.arm(invalid).is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        for connection in 1..=MAX_STATEMENT_OBSERVERS as u32 {
            fixture
                .owner
                .arm(client_arm(
                    &format!("token-{connection}"),
                    &queries[connection as usize - 1],
                    "SELECT 1",
                ))
                .unwrap();
            sessions.push(fixture.session(&queries[connection as usize - 1]));
        }
        assert!(
            fixture
                .owner
                .arm(client_arm("token-1", &queries[0], "SELECT 1"))
                .is_err()
        );
        assert!(
            fixture
                .owner
                .arm(client_arm(
                    "overflow",
                    &fixture.service.mint_client_query_id(),
                    "SELECT 1"
                ))
                .is_err()
        );
        fixture.owner.drain("token-1").unwrap();
        fixture.owner.state.lock().unwrap().next_generation = u64::MAX;
        assert!(
            fixture
                .owner
                .arm(client_arm("exhausted", &queries[0], "SELECT 1"))
                .is_err()
        );
        assert_eq!(calls.load(Ordering::Relaxed), MAX_STATEMENT_OBSERVERS);
        assert!(
            !fixture
                .role
                .scope()
                .observations()
                .iter()
                .any(|event| event.event == "hit")
        );
        drop(sessions);
    }

    #[test]
    fn installed_root_observer_uses_only_the_original_finite_weak_generation() {
        let fixture = ObserverFixture::new();
        let session = fixture.arm_session("root-selected", "SELECT 1");
        let mut statement = fixture.service.begin_statement(session.token()).unwrap();
        let handle = fixture
            .owner
            .bind_statement(statement.token(), "SELECT 1")
            .unwrap()
            .unwrap();
        let execution = QueryExecutionId::new(
            QueryId::new(-19, 41),
            novarocks_execution_types::AttemptId::new(1).unwrap(),
        )
        .unwrap();
        let diagnostics = crate::lifecycle_diagnostics::CoordinatorLifecycleDiagnostics::default();
        assert!(diagnostics.root_observer_for_execution(execution).is_none());
        diagnostics.activate(&fixture.owner).unwrap();
        assert!(diagnostics.root_observer_for_execution(execution).is_none());
        handle.bind_attempt(execution);
        let original_strong_count = Arc::strong_count(&fixture.owner);
        let observer = diagnostics.root_observer_for_execution(execution).unwrap();
        assert_eq!(Arc::strong_count(&fixture.owner), original_strong_count);
        let fact = StatementRootStatusObservation {
            root: TaskIdentity::new(
                execution,
                novarocks_execution_types::StageId::new(2).unwrap(),
                novarocks_execution_types::TaskId::new(3).unwrap(),
                novarocks_cluster_types::testkit::worker_process_id(),
            ),
            installed: false,
            status_version: TaskStatusVersion::FIRST,
        };
        observer.publish_root_status(fact);
        assert!(
            !fixture
                .owner
                .peek("root-selected")
                .unwrap()
                .root_status
                .unwrap()
                .installed
        );
        fixture.owner.drain("root-selected").unwrap();
        statement.finish();
        let replacement_session = fixture.arm_session("root-selected", "SELECT 1");
        let mut statement = fixture
            .service
            .begin_statement(replacement_session.token())
            .unwrap();
        let rebound = fixture
            .owner
            .bind_statement(statement.token(), "SELECT 1")
            .unwrap()
            .unwrap();
        rebound.bind_attempt(execution);
        observer.publish_root_status(StatementRootStatusObservation {
            installed: true,
            ..fact
        });
        assert!(
            fixture
                .owner
                .peek("root-selected")
                .unwrap()
                .root_status
                .is_none()
        );
        fixture.owner.close_observation();
        assert!(diagnostics.root_observer_for_execution(execution).is_none());
        statement.finish();
    }

    #[test]
    fn a_compiled_observer_with_no_grant_has_no_owner_or_secret_source() {
        assert!(
            StatementObservationOwner::from_grants(Vec::new())
                .unwrap()
                .is_none()
        );
    }
}

#[cfg(novarocks_dev_controls)]
impl novarocks_coordination::diagnostics::RootReadObserver for StatementObservationHandle {
    fn observe_first_root_read(
        &self,
        request: &novarocks_execution_types::root_result::RootResultRead,
    ) {
        self.observe_first_root_read(request)
    }
    fn observe_root_delivery(&self, root: novarocks_execution_types::TaskIdentity, sequence: u64) {
        self.observe_root_delivery(root, sequence)
    }
}
