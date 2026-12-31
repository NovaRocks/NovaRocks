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

//! Client query admission, management cancellation and protocol observation.

use super::{ActiveStatementCancellation, QueryApplicationControl};
use crate::cancellation::QueryCancellationReason;
use crate::cancellation::StatementDecision;
use crate::optimizer_rules::OptimizerRuleSummary;
use crate::session_control::{
    ClientQueryId, QueryCancelOutcome, QueryControlError, SessionIdentity, SessionToken,
    StatementToken,
};
use crate::statement_error::StatementError;
use novarocks_execution_types::QueryId;
use novarocks_statement_context::statement_usage::StatementSample;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant, SystemTime};

mod execution_detail;
pub use execution_detail::*;
mod execution_info;
use execution_info::StatementExecutionInfo;
pub use execution_info::{
    RefusedStages, StatementExecutionError, StatementExecutionSnapshot, StatementExecutionWriter,
    StatementMemoryStatistics, StatementOutputStageGraph, StatementStagePlan,
    StatementStageSnapshot, StatementStageState, StatementTaskAcceptance, StatementTaskObservation,
};
mod facts;
mod history;
mod summary;
pub use facts::{ClientQueryFacts, ClientQuerySession, ClientQuerySubmission, ClientQueryWarning};
use history::RecentClientQueries;
pub use summary::{ClientQuerySummary, ClientQueryWork};

/// The original UTF-8 text allocation, shared by the protocol request and any
/// authorized observer. Retention follows the backing through its last alias.
#[derive(Clone)]
pub struct ClientQueryText(Arc<TextBacking>);

struct TextBacking {
    value: String,
    original_observation: OnceLock<OriginalTextObservation>,
}

impl ClientQueryText {
    pub fn new(value: String) -> Self {
        Self(Arc::new(TextBacking {
            value,
            original_observation: OnceLock::new(),
        }))
    }

    pub fn as_str(&self) -> &str {
        &self.0.value
    }

    /// Track this one original allocation through its actual last alias.
    /// Re-observing the same backing adds neither capacity nor another charge.
    pub fn observe_original_backing(&self, tracker: &ClientQueryTextTracker) {
        if let Some(bytes) = self.retained_bytes() {
            self.0
                .original_observation
                .get_or_init(|| tracker.observe(bytes));
        }
    }

    fn retained_bytes(&self) -> Option<usize> {
        use novarocks_scalar_types::owned_resources::layout::arc_layout;
        let header = arc_layout(std::alloc::Layout::new::<TextBacking>()).ok()?;
        header.size().checked_add(self.0.value.capacity())
    }
}

impl std::fmt::Debug for ClientQueryText {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientQueryText")
            .field("length", &self.0.value.len())
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ClientQueryTextBackingStatus {
    pub requested_bytes: usize,
    pub backings: usize,
}

/// Listener-local counters. Removing a protocol entry does not remove its
/// accounting while history or an authorized reader owns the same allocation.
#[derive(Clone, Default)]
pub struct ClientQueryTextTracker(Arc<Mutex<ClientQueryTextBackingStatus>>);

impl ClientQueryTextTracker {
    pub fn status(&self) -> ClientQueryTextBackingStatus {
        *self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn observe(&self, bytes: usize) -> OriginalTextObservation {
        let mut status = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        status.requested_bytes = status
            .requested_bytes
            .checked_add(bytes)
            .expect("nonaliasing observed allocations fit the process address space");
        status.backings += 1;
        OriginalTextObservation {
            tracker: self.clone(),
            bytes,
        }
    }
}

struct OriginalTextObservation {
    tracker: ClientQueryTextTracker,
    bytes: usize,
}

impl Drop for OriginalTextObservation {
    fn drop(&mut self) {
        let mut status = self
            .tracker
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        status.backings -= 1;
        status.requested_bytes -= self.bytes;
    }
}

/// A wall-clock observation paired with the same event's monotonic instant.
#[derive(Clone, Copy, Debug)]
pub struct ClientQueryTime {
    pub(crate) monotonic: Instant,
    pub(crate) wall_clock: SystemTime,
}

impl ClientQueryTime {
    pub fn now() -> Self {
        Self::new(Instant::now(), SystemTime::now())
    }

    pub fn new(monotonic: Instant, wall_clock: SystemTime) -> Self {
        Self {
            monotonic,
            wall_clock,
        }
    }
}

/// The typed protocol error identity selected by the same original projection
/// that supplies the terminal page. History does not retain the page or error body.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ClientQueryFailure {
    pub code: i32,
    pub name: &'static str,
    pub error_type: &'static str,
}

pub const ADMINISTRATIVELY_KILLED: ClientQueryFailure = ClientQueryFailure {
    code: 38,
    name: "ADMINISTRATIVELY_KILLED",
    error_type: "USER_ERROR",
};
pub const USER_CANCELED: ClientQueryFailure = ClientQueryFailure {
    code: 3,
    name: "USER_CANCELED",
    error_type: "USER_ERROR",
};
pub const ABANDONED_QUERY: ClientQueryFailure = ClientQueryFailure {
    code: 2,
    name: "ABANDONED_QUERY",
    error_type: "USER_ERROR",
};

fn protocol_cancellation_error(reason: &QueryCancellationReason) -> Option<ClientQueryFailure> {
    match reason {
        QueryCancellationReason::ClientCancelRequested => Some(USER_CANCELED),
        QueryCancellationReason::ClientDisconnected => Some(ABANDONED_QUERY),
        _ => None,
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ClientQueryConclusion {
    Finished,
    Failed(ClientQueryFailure),
    ManagementCancellation(Arc<ManagementCancellationReceipt>),
}

impl ClientQueryConclusion {
    pub fn failure(&self) -> Option<ClientQueryFailure> {
        match self {
            Self::Finished => None,
            Self::Failed(error) => Some(*error),
            Self::ManagementCancellation(receipt) => Some(if receipt.is_user_cancel() {
                USER_CANCELED
            } else {
                ADMINISTRATIVELY_KILLED
            }),
        }
    }
}

/// Which original startup/statement boundary decided the accepted kill. A
/// claimed target keeps the same identity until the precise generation binds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ManagementCancellationCut {
    Registered,
    Claimed,
    Statement(StatementToken),
}

/// SQL callers supply a live session. An independent management caller supplies
/// its authenticated identity and cannot borrow the target's session.
#[derive(Debug, Eq, PartialEq)]
pub enum ManagementCancellationRequest {
    SqlKill {
        requester: SessionToken,
        message: Option<Box<str>>,
    },
    Cancel {
        user: Arc<str>,
    },
    Kill {
        user: Arc<str>,
        message: Box<str>,
    },
}

#[derive(Debug, Eq, PartialEq)]
pub struct ManagementCancellationReceipt {
    query: ClientQueryId,
    request: ManagementCancellationRequest,
    user: Arc<str>,
    cut: ManagementCancellationCut,
}

impl ManagementCancellationReceipt {
    pub fn query_id(&self) -> &ClientQueryId {
        &self.query
    }

    pub fn requester(&self) -> Option<SessionToken> {
        match &self.request {
            ManagementCancellationRequest::SqlKill { requester, .. } => Some(*requester),
            _ => None,
        }
    }

    pub fn is_user_cancel(&self) -> bool {
        matches!(self.request, ManagementCancellationRequest::Cancel { .. })
    }

    pub fn user(&self) -> &str {
        &self.user
    }

    pub fn message(&self) -> Option<&str> {
        match &self.request {
            ManagementCancellationRequest::SqlKill { message, .. } => message.as_deref(),
            ManagementCancellationRequest::Cancel { .. } => None,
            ManagementCancellationRequest::Kill { message, .. } => Some(message),
        }
    }

    pub fn cut(&self) -> ManagementCancellationCut {
        self.cut
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ClientQueryCancellation {
    Management(Arc<ManagementCancellationReceipt>),
    Protocol(QueryCancellationReason),
}

/// Identity belongs to the registration, and remains valid independently of
/// the history horizon while the original protocol entry holds a reference.
#[derive(Clone)]
pub struct ClientQueryRegistration(Arc<ClientRegistration>);

struct ClientRegistration {
    decision: OnceLock<Weak<StatementDecision>>,
    admission: OnceLock<crate::cancellation::deadlines::StatementObservation>,
    statement: Arc<crate::identity::StatementIdentity>,
    brand: Weak<()>,
    id: ClientQueryId,
    cancellation: OnceLock<ClientQueryCancellation>,
    cancellation_requested: tokio::sync::Notify,
    conclusion: OnceLock<ClientQueryConclusion>,
    success_sealed: AtomicBool,
    history_message: OnceLock<Weak<history::FailureMessage>>,
    /// Owned by the live row and then by history, never by a replayed page.
    facts: Weak<ClientQueryFacts>,
    execution: Weak<StatementExecutionInfo>,
    delivery_execution: Mutex<Option<Arc<StatementExecutionInfo>>>,
}

impl ClientQueryRegistration {
    fn new(
        brand: &Arc<()>,
        id: ClientQueryId,
        statement: Arc<crate::identity::StatementIdentity>,
        facts: &Arc<ClientQueryFacts>,
    ) -> Self {
        let execution = Arc::<StatementExecutionInfo>::default();
        Self(Arc::new(ClientRegistration {
            decision: OnceLock::new(),
            admission: OnceLock::new(),
            statement,
            brand: Arc::downgrade(brand),
            id,
            cancellation: OnceLock::new(),
            cancellation_requested: tokio::sync::Notify::new(),
            conclusion: OnceLock::new(),
            success_sealed: AtomicBool::new(false),
            history_message: OnceLock::new(),
            facts: Arc::downgrade(facts),
            execution: Arc::downgrade(&execution),
            delivery_execution: Mutex::new(Some(execution)),
        }))
    }

    pub fn statement(&self) -> &Arc<crate::identity::StatementIdentity> {
        &self.0.statement
    }

    /// Absent once history no longer keeps this statement.
    pub fn facts(&self) -> Option<Arc<ClientQueryFacts>> {
        self.0.facts.upgrade()
    }

    /// Called after settlement resolves any racing cancellation. Only history
    /// owns the optional copy, so replay cannot keep it alive after eviction.
    pub fn retain_public_failure(&self, failure: ClientQueryFailure, message: &str) {
        if self
            .0
            .conclusion
            .get()
            .and_then(ClientQueryConclusion::failure)
            == Some(failure)
            && let Some(slot) = self.0.history_message.get().and_then(Weak::upgrade)
        {
            slot.retain(message);
        }
    }

    pub fn id(&self) -> &ClientQueryId {
        &self.0.id
    }

    pub fn decision(&self) -> Option<Arc<StatementDecision>> {
        self.0.decision.get()?.upgrade()
    }

    pub fn admission(&self) -> Option<&crate::cancellation::deadlines::StatementObservation> {
        self.0.admission.get()
    }

    /// The one interpretation of this statement's progress. It follows the facts
    /// that were entered and never the order of the states. Reading it takes no
    /// registry lock, so a page can be encoded with it.
    // Design: ADR-0452 (docs/adr/ADR-0452-report-statement-progress-and-usage-from-the-original-statement.md)
    pub fn state(&self) -> ClientQueryState {
        let sample = self
            .decision()
            .map(|decision| decision.usage_reader().sample());
        self.state_with(&sample.unwrap_or_default())
    }

    fn state_with(&self, sample: &StatementSample) -> ClientQueryState {
        if let Some(conclusion) = self.0.conclusion.get() {
            return match conclusion.failure() {
                None => ClientQueryState::Finished,
                Some(_) => ClientQueryState::Failed,
            };
        }
        if self.0.success_sealed.load(Ordering::Acquire) {
            return ClientQueryState::Finishing;
        }
        if let Some(stage) = self
            .decision()
            .and_then(|decision| decision.progress.stage(sample.advanced))
        {
            return stage;
        }
        // A group grant can precede the statement claiming its place.
        match self.admission() {
            Some(facts) if facts.admission.snapshot().claimed_at().is_some() => {
                ClientQueryState::WaitingForResources
            }
            _ => ClientQueryState::Queued,
        }
    }

    /// Take the current execution facts, or the snapshot frozen by settlement.
    pub fn execution_snapshot(&self) -> StatementExecutionSnapshot {
        self.0
            .execution
            .upgrade()
            .map_or_else(StatementExecutionSnapshot::default, |execution| {
                execution.snapshot()
            })
    }

    /// Reuse the display number assigned to this stage by its original attempt.
    pub fn stage_output_number(
        &self,
        execution: novarocks_execution_types::QueryExecutionId,
        stage: novarocks_execution_types::StageId,
    ) -> Option<u32> {
        self.0
            .execution
            .upgrade()?
            .stage_output_number(execution, stage)
    }

    /// Read the latest exact observation without revising any exposed page.
    pub fn observed_task_final_counters(
        &self,
        task: novarocks_execution_types::TaskIdentity,
    ) -> Option<novarocks_execution_types::TaskFinalCounters> {
        self.0
            .execution
            .upgrade()?
            .observed_task_final_counters(task)
    }

    /// Only an already selected success waits for outstanding observation.
    /// Failure and cancellation use the synchronous settlement snapshot.
    pub async fn finished_execution_snapshot(&self) -> Option<StatementExecutionSnapshot> {
        match self.0.conclusion.get() {
            Some(ClientQueryConclusion::Finished) => {
                Some(self.0.execution.upgrade()?.finished_snapshot().await)
            }
            _ => None,
        }
    }

    /// Once the exact terminal bytes are installed, replays own the Page.
    /// Original execution observers independently retain the raw graph through
    /// their actual exit and may still accept exact late facts.
    pub fn release_execution_delivery(&self) {
        if self.0.conclusion.get().is_none() {
            return;
        }
        let delivery_execution = self.0.delivery_execution.lock().unwrap().take();
        if let Some(execution) = delivery_execution {
            execution.release_protocol_delivery();
        }
    }

    pub async fn cancellation_requested(&self) {
        loop {
            let changed = self.0.cancellation_requested.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.0.cancellation.get().is_some() {
                return;
            }
            changed.await;
        }
    }

    fn record_cancellation(&self, cancellation: ClientQueryCancellation) {
        self.0
            .cancellation
            .set(cancellation)
            .expect("single cancellation winner");
    }

    pub(super) fn notify_cancellation(&self) {
        self.0.cancellation_requested.notify_waiters();
    }
}

/// The one successful claim may be handed to Session registration only once.
#[must_use]
pub struct ClientQueryClaim(ClientQueryRegistration);

impl ClientQueryClaim {
    pub fn registration(&self) -> &ClientQueryRegistration {
        &self.0
    }
}

pub enum ClientQueryStart {
    Draining,
    Claimed(ClientQueryClaim),
    Cancelled,
    Unavailable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ClientQueryState {
    Queued,
    WaitingForResources,
    Planning,
    Starting,
    Running,
    Finishing,
    Finished,
    Failed,
}

impl ClientQueryState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "QUEUED",
            Self::WaitingForResources => "WAITING_FOR_RESOURCES",
            Self::Planning => "PLANNING",
            Self::Starting => "STARTING",
            Self::Running => "RUNNING",
            Self::Finishing => "FINISHING",
            Self::Finished => "FINISHED",
            Self::Failed => "FAILED",
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ClientQueryColumns {
    pub user: bool,
    pub source: bool,
    pub query: bool,
}

impl ClientQueryColumns {
    const ALL: Self = Self {
        user: true,
        source: true,
        query: true,
    };
}

#[derive(Debug)]
pub struct ClientQueryObservation {
    pub query_id: ClientQueryText,
    pub state: ClientQueryState,
    pub user: Option<ClientQueryText>,
    pub source: Option<ClientQueryText>,
    pub query: Option<ClientQueryText>,
    /// One read of the original statement's admission events for this row.
    pub admission: Option<novarocks_query_admission::AdmissionObservation>,
    pub results: Option<novarocks_query_results::ResultObservation>,
    /// What its Tasks reported. Fixed once the query settles, whatever becomes
    /// of its retained details.
    pub usage: StatementSample,
    /// Dispatch time from admission submission to claim or prior failure.
    pub queued: Duration,
    pub resource_group_wait: Duration,
    registered_at: Instant,
    pub analysis: Option<Duration>,
    pub planning: Option<Duration>,
    /// Since success was first sealed. Absent for a query that never got there.
    pub finishing: Option<Duration>,
    pub created: SystemTime,
    pub claimed: Option<SystemTime>,
    pub started: Option<SystemTime>,
    pub last_heartbeat: Option<SystemTime>,
    pub end: Option<SystemTime>,
    pub error: Option<ClientQueryFailure>,
}

impl ClientQueryObservation {
    pub fn group_event_time(&self, event: tokio::time::Instant) -> Option<SystemTime> {
        self.created.checked_add(
            event
                .into_std()
                .checked_duration_since(self.registered_at)?,
        )
    }
}

#[derive(Debug)]
pub struct ClientQueryDetail {
    pub process: novarocks_cluster_types::CoordinatorProcessId,
    pub current_group: Option<novarocks_query_admission::AdmissionPath>,
    pub failure_message: Option<ClientQueryText>,
    pub facts: Arc<ClientQueryFacts>,
    pub observation: ClientQueryObservation,
    pub elapsed: Duration,
    pub execution: StatementExecutionSnapshot,
    pub attempts: Box<[StatementDetailAttempt]>,
    /// Root-stage facts kept when per-attempt backing was discarded.
    pub pruned_output_stage: Option<StatementDetailStage>,
    /// The slowest optimizer rules and steps first. Empty when pruned.
    pub optimizer_rules: Vec<OptimizerRuleSummary>,
    pub pruned: bool,
    pub storage_unavailable: bool,
}

/// What the query pages show of one statement. It needs no execution graph,
/// so discarding the graph changes nothing here.
#[derive(Debug)]
pub struct ClientQueryDescription {
    /// Its usage is the page's own reading, which late reports still raise
    /// until it is fixed.
    pub observation: ClientQueryObservation,
    pub facts: Arc<ClientQueryFacts>,
    pub principal: Arc<str>,
    pub original_user: Arc<str>,
    pub elapsed: Duration,
    pub current_group: Option<novarocks_query_admission::AdmissionPath>,
    pub failure_message: Option<ClientQueryText>,
    /// The statement has settled, its usage is fixed and its public failure
    /// text is known or will never be.
    pub finalized: bool,
    /// The history gave up the execution details of this statement.
    pub pruned: bool,
}

/// The original registration a viewer may see. It can leave history before it
/// is described.
pub struct VisibleQuery(pub(crate) ClientQueryText);

#[derive(Debug)]
#[allow(
    clippy::large_enum_variant,
    reason = "return the owned detail directly to the caller for serialization"
)]
pub enum ClientQueryDetailLookup {
    Found(ClientQueryDetail),
    Forbidden,
    Missing,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ClientQueryEvent {
    Admitted,
    AnalysisStarted,
    AnalysisFinished,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ClientQueryHistoryConfig {
    pub max_history: usize,
    pub min_expire_age: Duration,
    /// How many optimizer rules a query detail lists. History keeps them all.
    pub reported_rule_stats_limit: usize,
}

impl Default for ClientQueryHistoryConfig {
    fn default() -> Self {
        Self {
            max_history: 100,
            min_expire_age: Duration::from_secs(15 * 60),
            reported_rule_stats_limit: 10,
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ClientQueryHistoryStatus {
    pub failure_messages: ClientQueryTextBackingStatus,
    /// Requested bytes of the statement facts kept by completed rows.
    pub facts_bytes: usize,
    pub rows: usize,
    pub oldest_finished: Option<Instant>,
    pub next_expiry: Option<Instant>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum KillClientQueryError {
    Authorization(novarocks_access_control::AccessError),
    InvalidId,
    UnknownRequester,
    PermissionDenied,
    NotFound,
    NotRunning,
    Work(StatementError),
}

#[doc(hidden)]
pub trait ClientQueryLifecyclePort: Send + Sync {
    fn optimizer_rule_totals(&self) -> &crate::optimizer_rules::OptimizerRuleTotals;
    fn register_client_query(
        &self,
        id: ClientQueryId,
        statement: Arc<crate::identity::StatementIdentity>,
        submission: ClientQuerySubmission,
        text: Option<&ClientQueryText>,
        time: ClientQueryTime,
    ) -> Result<ClientQueryRegistration, QueryControlError>;
    fn withdraw_client_query(&self, registration: &ClientQueryRegistration) -> bool;
    fn claim_client_query(
        &self,
        registration: &ClientQueryRegistration,
        time: ClientQueryTime,
    ) -> ClientQueryStart;
    fn register_claimed_session(
        &self,
        identity: SessionIdentity,
        claim: ClientQueryClaim,
    ) -> Result<SessionToken, QueryControlError>;
    fn statement_connector_identity(
        &self,
        statement: StatementToken,
    ) -> Option<novarocks_connector_types::ConnectorIdentity>;
    fn statement_execution_writer(
        &self,
        statement: StatementToken,
    ) -> Option<StatementExecutionWriter>;
    fn touch_client_query(&self, registration: &ClientQueryRegistration, time: ClientQueryTime);
    fn request_unstarted_client_cancel(
        &self,
        registration: &ClientQueryRegistration,
        reason: QueryCancellationReason,
    ) -> bool;
    fn client_query_cancellation(
        &self,
        registration: &ClientQueryRegistration,
    ) -> Option<ClientQueryCancellation>;
    fn settle_client_query(
        &self,
        registration: &ClientQueryRegistration,
        proposed: ClientQueryConclusion,
        time: ClientQueryTime,
    ) -> Option<ClientQueryConclusion>;
    fn record_admission(
        &self,
        statement: StatementToken,
        admission: crate::cancellation::deadlines::StatementObservation,
    ) -> bool;
    fn record_client_query_event(
        &self,
        statement: StatementToken,
        event: ClientQueryEvent,
        time: ClientQueryTime,
    ) -> bool;
    fn request_query_cancellation(
        &self,
        expected: &ClientQueryText,
        request: ManagementCancellationRequest,
        now: ClientQueryTime,
    ) -> Result<Option<Arc<ManagementCancellationReceipt>>, KillClientQueryError>;
    fn observe_client_query(
        &self,
        expected: &ClientQueryText,
        columns: ClientQueryColumns,
        now: ClientQueryTime,
    ) -> Option<ClientQueryObservation>;
    fn observe_client_query_detail(
        &self,
        expected: &ClientQueryText,
        pruned: bool,
        now: ClientQueryTime,
    ) -> ClientQueryDetailLookup;
    fn describe_client_query(
        &self,
        expected: &ClientQueryText,
        now: ClientQueryTime,
    ) -> Option<ClientQueryDescription>;
    /// The same reading with the current output of the statement. Only while
    /// that output can still change does it hold back `finalized`.
    fn describe_client_query_output(
        &self,
        expected: &ClientQueryText,
        now: ClientQueryTime,
    ) -> Option<(ClientQueryDescription, Option<StatementDetailAttempt>)>;
    fn query_owner(
        &self,
        id: &str,
        now: ClientQueryTime,
    ) -> Option<(ClientQueryText, ClientQueryText)>;
    fn next_query_owner(
        &self,
        after: Option<&str>,
        now: ClientQueryTime,
    ) -> Option<(ClientQueryText, ClientQueryText)>;
    /// The live client query behind each of these executions. An execution whose
    /// details were given up is left out.
    fn executing_client_queries(
        &self,
        executions: &BTreeSet<QueryId>,
    ) -> Vec<(QueryId, ClientQueryText)>;
    fn subscribe_client_query_history(&self) -> tokio::sync::watch::Receiver<Option<Instant>>;
    fn client_query_summary(&self) -> ClientQuerySummary;
    fn client_query_history_status(&self) -> ClientQueryHistoryStatus;
    fn evict_client_query_history(&self, now: Instant) -> ClientQueryHistoryStatus;
}

#[derive(Default)]
struct EventTimes {
    admitted: Option<ClientQueryTime>,
    analysis_started: Option<ClientQueryTime>,
    analysis_finished: Option<ClientQueryTime>,
    finishing: Option<ClientQueryTime>,
}

impl EventTimes {
    fn record(&mut self, event: ClientQueryEvent, time: ClientQueryTime) -> bool {
        let target = match event {
            ClientQueryEvent::Admitted => &mut self.admitted,
            ClientQueryEvent::AnalysisStarted => &mut self.analysis_started,
            ClientQueryEvent::AnalysisFinished if self.analysis_started.is_some() => {
                &mut self.analysis_finished
            }
            _ => return false,
        };
        if target.is_some() {
            return false;
        }
        *target = Some(time);
        true
    }
}

struct ObservationTimes {
    usage: StatementSample,
    registered_at: Instant,
    // History retains the event source because settlement precedes release.
    admission: Option<crate::cancellation::deadlines::StatementObservation>,
    analysis: Option<Duration>,
    planning: Option<Duration>,
    finishing: Option<Duration>,
    created: SystemTime,
    claimed: Option<SystemTime>,
    started: Option<SystemTime>,
    last_heartbeat: Option<SystemTime>,
}

impl ObservationTimes {
    fn snapshot(query: &LiveQuery, usage: StatementSample, now: ClientQueryTime) -> Self {
        let times = &query.events;
        let elapsed = |start: ClientQueryTime, end: Option<ClientQueryTime>| {
            end.unwrap_or(now)
                .monotonic
                .saturating_duration_since(start.monotonic)
        };
        let admission = query.registration.admission();
        let progress = query.decision.as_ref().map(|decision| &decision.progress);
        Self {
            usage,
            admission: admission.cloned(),
            registered_at: query.created.monotonic,
            analysis: times
                .analysis_started
                .map(|start| elapsed(start, times.analysis_finished)),
            planning: progress.and_then(|progress| progress.planning_time(now)),
            finishing: times.finishing.map(|start| elapsed(start, None)),
            created: query.created.wall_clock,
            claimed: query.claimed.map(|time| time.wall_clock),
            started: progress.and_then(|progress| progress.started()),
            last_heartbeat: query.last_heartbeat.map(|time| time.wall_clock),
        }
    }

    fn observation(
        &self,
        query_id: ClientQueryText,
        now: ClientQueryTime,
        state: ClientQueryState,
        user: Option<ClientQueryText>,
        source: Option<ClientQueryText>,
        query: Option<ClientQueryText>,
        end: Option<SystemTime>,
        error: Option<ClientQueryFailure>,
    ) -> ClientQueryObservation {
        let admission = self
            .admission
            .as_ref()
            .map(|source| source.admission.snapshot());
        ClientQueryObservation {
            query_id,
            state,
            user,
            source,
            query,
            end,
            error,
            queued: admission.as_ref().map_or(Duration::ZERO, |facts| {
                facts.queued_duration(now.monotonic.into())
            }),
            resource_group_wait: admission.as_ref().map_or(Duration::ZERO, |facts| {
                facts.wait_duration(now.monotonic.into())
            }),
            admission,
            usage: self.usage,
            results: self.admission.as_ref().map(|source| source.results.clone()),
            registered_at: self.registered_at,
            analysis: self.analysis,
            planning: self.planning,
            finishing: self.finishing,
            created: self.created,
            claimed: self.claimed,
            started: self.started,
            last_heartbeat: self.last_heartbeat,
        }
    }
}

struct LiveQuery {
    registration: ClientQueryRegistration,
    id: ClientQueryText,
    user: ClientQueryText,
    source: Option<ClientQueryText>,
    facts: Arc<ClientQueryFacts>,
    text: Option<Weak<TextBacking>>,
    created: ClientQueryTime,
    claimed: Option<ClientQueryTime>,
    session: Option<SessionToken>,
    statement: Option<StatementToken>,
    // A protocol command or unwind can close the statement before its original
    // conclusion reaches history. Keep that same running place until then.
    decision: Option<Arc<StatementDecision>>,
    last_heartbeat: Option<ClientQueryTime>,
    events: EventTimes,
}

impl LiveQuery {
    fn observe(&self, columns: ClientQueryColumns, now: ClientQueryTime) -> ClientQueryObservation {
        let text = columns
            .query
            .then(|| self.text.as_ref()?.upgrade().map(ClientQueryText))
            .flatten();
        let usage = self.usage();
        ObservationTimes::snapshot(self, usage, now).observation(
            self.id.clone(),
            now,
            self.registration.state_with(&usage),
            columns.user.then(|| self.user.clone()),
            self.source.as_ref().filter(|_| columns.source).cloned(),
            text,
            None,
            None,
        )
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ClientBusiness {
    pub active: usize,
    pub rejected: u64,
    pub completed_during_drain: u64,
}

pub(super) struct ClientQueries {
    rejected: u64,
    completed_during_drain: u64,
    closed: bool,
    changed: tokio::sync::watch::Sender<()>,
    brand: Arc<()>,
    active: BTreeMap<ClientQueryId, LiveQuery>,
    history: RecentClientQueries,
    /// Handed over once by each settled statement. It outlives the history.
    settled: ClientQueryWork,
}

impl Default for ClientQueries {
    fn default() -> Self {
        Self::new(None)
    }
}

impl ClientQueries {
    pub(super) fn new(config: Option<ClientQueryHistoryConfig>) -> Self {
        Self {
            closed: false,
            rejected: 0,
            completed_during_drain: 0,
            changed: tokio::sync::watch::Sender::new(()),
            brand: Arc::new(()),
            active: BTreeMap::new(),
            history: RecentClientQueries::new(config),
            settled: ClientQueryWork::default(),
        }
    }

    fn belongs_to_owner(&self, registration: &ClientQueryRegistration) -> bool {
        std::ptr::eq(registration.0.brand.as_ptr(), Arc::as_ptr(&self.brand))
    }

    fn live_for(&mut self, registration: &ClientQueryRegistration) -> Option<&mut LiveQuery> {
        self.active
            .get_mut(registration.id())
            .filter(|active| Arc::ptr_eq(&active.registration.0, &registration.0))
    }

    pub(super) fn bind_claim(
        &mut self,
        identity: &SessionIdentity,
        claim: &ClientQueryClaim,
    ) -> Result<(), QueryControlError> {
        let crate::session_control::SessionOrigin::ClientStatement(query) = identity.origin();
        let live = self
            .live_for(&claim.0)
            .ok_or(QueryControlError::StaleSession)?;
        if claim.0.id() != query
            || live.registration.statement() != identity.statement()
            || live.session.is_some()
            || live.claimed.is_none()
        {
            return Err(QueryControlError::StaleSession);
        }
        if live.registration.0.cancellation.get().is_some() {
            return Err(QueryControlError::ClientQueryCancelled);
        }
        Ok(())
    }

    pub(super) fn install_session(&mut self, claim: ClientQueryClaim, session: SessionToken) {
        // The same control lock has held the verified original claim since
        // before Session registration associated the ID and its principal.
        self.live_for(&claim.0)
            .expect("verified client query claim")
            .session = Some(session);
    }

    pub(super) fn reserve_unclaimed_identity(&self, query: &ClientQueryId) -> bool {
        self.active.contains_key(query) || self.history.get(query.as_str()).is_some()
    }

    pub(super) fn execution_writer(
        &self,
        query: &ClientQueryId,
        statement: StatementToken,
    ) -> Option<StatementExecutionWriter> {
        let live = self.active.get(query)?;
        if live.statement != Some(statement) {
            return None;
        }
        live.registration
            .0
            .execution
            .upgrade()
            .map(StatementExecutionWriter::new)
    }

    pub(super) fn install_statement(
        &mut self,
        query: &ClientQueryId,
        token: StatementToken,
        decision: Option<Arc<StatementDecision>>,
    ) -> Result<(), QueryControlError> {
        let live = self
            .active
            .get_mut(query)
            .ok_or(QueryControlError::StaleSession)?;
        if live.session != Some(token.session()) || live.statement.is_some() {
            return Err(QueryControlError::StaleSession);
        }
        if live.registration.0.cancellation.get().is_some() {
            return Err(QueryControlError::ClientQueryCancelled);
        }
        live.statement = Some(token);
        if let Some(decision) = &decision {
            let _ = live.registration.0.decision.set(Arc::downgrade(decision));
            decision.describe_in(&live.facts, live.registration.statement().user());
        }
        live.decision = decision;
        Ok(())
    }

    // A withdrawn queue entry has no execution owner to carry the original
    // disconnect through settlement. Once granted, the executor may already
    // have selected a failure that a later protocol command must not replace.
    pub(super) fn record_queued_protocol_cancellation(
        &self,
        query: &ClientQueryId,
        session: SessionToken,
        reason: QueryCancellationReason,
    ) -> Option<ClientQueryRegistration> {
        if let Some(live) = self.active.get(query)
            && live.session == Some(session)
            && live.statement.is_some()
            && live.registration.0.cancellation.get().is_none()
            && protocol_cancellation_error(&reason).is_some()
        {
            live.registration
                .record_cancellation(ClientQueryCancellation::Protocol(reason));
            return Some(live.registration.clone());
        }
        None
    }

    pub(super) fn seal(&mut self, query: &ClientQueryId, statement: StatementToken) {
        if let Some(live) = self.active.get_mut(query)
            && live.statement == Some(statement)
        {
            live.registration
                .0
                .success_sealed
                .store(true, Ordering::Release);
            live.events
                .finishing
                .get_or_insert_with(ClientQueryTime::now);
        }
    }
}

impl QueryApplicationControl {
    /// Serialize closure with both POST and first GET. A claim is visible
    /// before a session exists and remains visible until protocol settlement.
    pub fn close_client_claims(&self) {
        let changed = {
            let mut state = self.lock();
            state.client_queries.closed = true;
            state.client_queries.changed.clone()
        };
        changed.send_replace(());
    }

    pub fn subscribe_client_business(&self) -> tokio::sync::watch::Receiver<()> {
        self.lock().client_queries.changed.subscribe()
    }

    pub fn client_business(&self) -> ClientBusiness {
        let state = self.lock();
        let queries = &state.client_queries;
        ClientBusiness {
            active: queries
                .active
                .values()
                .filter(|live| live.claimed.is_some())
                .count(),
            rejected: queries.rejected,
            completed_during_drain: queries.completed_during_drain,
        }
    }

    pub fn claimed_client_queries(&self) -> usize {
        self.client_business().active
    }
}

impl QueryApplicationControl {
    fn read_client_query(
        &self,
        expected: &ClientQueryText,
        output: bool,
        now: ClientQueryTime,
    ) -> Option<(ClientQueryDescription, Option<StatementDetailAttempt>)> {
        let state = self.lock();
        let queries = &state.client_queries;
        if let Some(live) = queries.active.get(expected.as_str()) {
            if !Arc::ptr_eq(&expected.0, &live.id.0) {
                return None;
            }
            let admission = live
                .registration
                .admission()
                .map(|source| source.admission.clone());
            let output = output
                .then(|| live.registration.0.execution.upgrade())
                .flatten()
                .and_then(|execution| execution.output_observation(now.monotonic).0);
            let mut description = ClientQueryDescription {
                observation: live.observe(ClientQueryColumns::ALL, now),
                facts: Arc::clone(&live.facts),
                principal: Arc::clone(&live.registration.statement().principal),
                original_user: Arc::clone(&live.registration.statement().original_user),
                elapsed: now
                    .monotonic
                    .saturating_duration_since(live.created.monotonic),
                current_group: None,
                failure_message: None,
                finalized: false,
                pruned: false,
            };
            drop(state);
            description.current_group = admission.and_then(|source| source.active_path());
            return Some((description, output));
        }
        let row = queries.history.get(expected.as_str())?;
        Arc::ptr_eq(&expected.0, &row.id.0).then(|| {
            if output {
                row.describe_output(now)
            } else {
                (row.describe(now), None)
            }
        })
    }
}

impl ClientQueryLifecyclePort for QueryApplicationControl {
    fn optimizer_rule_totals(&self) -> &crate::optimizer_rules::OptimizerRuleTotals {
        &self.rule_totals
    }

    fn register_client_query(
        &self,
        id: ClientQueryId,
        statement: Arc<crate::identity::StatementIdentity>,
        mut submission: ClientQuerySubmission,
        text: Option<&ClientQueryText>,
        time: ClientQueryTime,
    ) -> Result<ClientQueryRegistration, QueryControlError> {
        let mut state = self.lock();
        if state.client_queries.closed {
            state.client_queries.rejected += 1;
            return Err(QueryControlError::Draining);
        }
        if state.by_client_query.contains_key(&id)
            || state.client_queries.reserve_unclaimed_identity(&id)
        {
            return Err(QueryControlError::ClientQueryIdInUse);
        }
        let queries = &mut state.client_queries;
        let source = submission.source.take();
        let facts = Arc::new(ClientQueryFacts::new(submission));
        let registration = ClientQueryRegistration::new(
            &queries.brand,
            id.clone(),
            Arc::clone(&statement),
            &facts,
        );
        let live = LiveQuery {
            registration: registration.clone(),
            id: ClientQueryText::new(id.as_str().to_owned()),
            user: ClientQueryText::new(statement.user().to_string()),
            source: source.map(|source| ClientQueryText::new(source.to_string())),
            facts,
            text: text.map(|text| Arc::downgrade(&text.0)),
            created: time,
            claimed: None,
            session: None,
            statement: None,
            decision: None,
            last_heartbeat: Some(time),
            events: EventTimes::default(),
        };
        queries.active.insert(id, live);
        Ok(registration)
    }

    fn withdraw_client_query(&self, registration: &ClientQueryRegistration) -> bool {
        let mut state = self.lock();
        let queries = &mut state.client_queries;
        if queries.live_for(registration).is_some_and(|query| {
            query.claimed.is_none() && query.registration.0.cancellation.get().is_none()
        }) {
            queries.active.remove(registration.id());
            true
        } else {
            false
        }
    }

    fn claim_client_query(
        &self,
        registration: &ClientQueryRegistration,
        time: ClientQueryTime,
    ) -> ClientQueryStart {
        let mut state = self.lock();
        let closed = state.client_queries.closed;
        let Some(query) = state.client_queries.live_for(registration) else {
            return ClientQueryStart::Unavailable;
        };
        if registration.0.cancellation.get().is_some() {
            return ClientQueryStart::Cancelled;
        }
        if query.claimed.is_some() {
            return ClientQueryStart::Unavailable;
        }
        if closed {
            state.client_queries.rejected += 1;
            return ClientQueryStart::Draining;
        }
        query.claimed = Some(time);
        let changed = state.client_queries.changed.clone();
        drop(state);
        changed.send_replace(());
        ClientQueryStart::Claimed(ClientQueryClaim(registration.clone()))
    }

    fn register_claimed_session(
        &self,
        identity: SessionIdentity,
        claim: ClientQueryClaim,
    ) -> Result<SessionToken, QueryControlError> {
        self.register_client_session(identity, Some(claim))
    }

    fn statement_connector_identity(
        &self,
        statement: StatementToken,
    ) -> Option<novarocks_connector_types::ConnectorIdentity> {
        let state = self.lock();
        let session = state.sessions.get(&statement.session().key())?;
        let active = session.active.as_ref()?;
        (active.generation == statement.generation()).then(|| session.identity.effective.clone())
    }

    fn statement_execution_writer(
        &self,
        statement: StatementToken,
    ) -> Option<StatementExecutionWriter> {
        QueryApplicationControl::statement_execution_writer(self, statement)
    }

    fn touch_client_query(&self, registration: &ClientQueryRegistration, time: ClientQueryTime) {
        let mut state = self.lock();
        if let Some(query) = state.client_queries.live_for(registration)
            && query
                .last_heartbeat
                .is_none_or(|previous| previous.monotonic <= time.monotonic)
        {
            query.last_heartbeat = Some(time);
        }
    }

    fn request_unstarted_client_cancel(
        &self,
        registration: &ClientQueryRegistration,
        reason: QueryCancellationReason,
    ) -> bool {
        let mut state = self.lock();
        let Some(query) = state.client_queries.live_for(registration) else {
            return false;
        };
        if query.statement.is_some()
            || registration.0.cancellation.get().is_some()
            || protocol_cancellation_error(&reason).is_none()
        {
            return false;
        }
        registration.record_cancellation(ClientQueryCancellation::Protocol(reason));
        drop(state);
        registration.notify_cancellation();
        true
    }

    fn client_query_cancellation(
        &self,
        registration: &ClientQueryRegistration,
    ) -> Option<ClientQueryCancellation> {
        // Acquire the same authority after a Work waiter wakes. A winning Work
        // cancellation and the complete management receipt linearize here.
        let state = self.lock();
        if state.client_queries.belongs_to_owner(registration) {
            registration.0.cancellation.get().cloned()
        } else {
            None
        }
    }

    fn settle_client_query(
        &self,
        registration: &ClientQueryRegistration,
        proposed: ClientQueryConclusion,
        time: ClientQueryTime,
    ) -> Option<ClientQueryConclusion> {
        let mut state = self.lock();
        let queries = &mut state.client_queries;
        if !queries.belongs_to_owner(registration) {
            return None;
        }
        if let Some(original) = registration.0.conclusion.get() {
            return Some(original.clone());
        }
        queries.live_for(registration)?;

        let conclusion = match registration.0.cancellation.get() {
            Some(ClientQueryCancellation::Management(receipt)) => {
                ClientQueryConclusion::ManagementCancellation(Arc::clone(receipt))
            }
            Some(ClientQueryCancellation::Protocol(reason)) => ClientQueryConclusion::Failed(
                protocol_cancellation_error(reason).expect("original protocol cancellation"),
            ),
            _ if matches!(proposed, ClientQueryConclusion::ManagementCancellation(_)) => {
                return None;
            }
            _ => proposed,
        };
        let live = queries
            .active
            .remove(registration.id())
            .expect("verified original registration");
        let execution = registration
            .0
            .execution
            .upgrade()
            .expect("original execution information belongs to the active delivery");
        if matches!(conclusion, ClientQueryConclusion::Finished) {
            live.facts.finish_references();
        }
        // Reports that arrive later still count for quotas and diagnostics.
        // A statement that was never installed used nothing.
        let usage = live
            .decision
            .as_ref()
            .map(|decision| decision.settle_usage())
            .unwrap_or_default();
        queries.settled.add(&usage.work);
        let decision = live.decision.clone();
        if live.claimed.is_some() {
            if queries.closed {
                queries.completed_during_drain += 1;
            }
            if decision.as_ref().is_some_and(|d| {
                matches!(
                    d.place.outcome(),
                    novarocks_query_admission::DecisionOutcome::Failed(reason, _) if reason.is_rejection()
                )
            }) {
                queries.rejected += 1;
            }
        }
        if let Some(decision) = &decision {
            decision.freeze_silent();
        }
        let deadline = decision
            .as_ref()
            .and_then(|decision| decision.cancellation().deadline())
            .map(tokio::time::Instant::into_std);
        execution.settle(
            matches!(conclusion, ClientQueryConclusion::Finished),
            deadline,
            self.termination_timeout,
        );
        registration
            .0
            .conclusion
            .set(conclusion.clone())
            .expect("single protocol conclusion");
        let rules = decision
            .as_ref()
            .map(|decision| decision.rule_summaries())
            .unwrap_or_default();
        let changed = queries.changed.clone();
        let released =
            queries
                .history
                .retain(live, usage, conclusion.failure(), time, execution, rules);
        drop(state);
        if let Some(decision) = decision {
            decision.publish_settlement();
        }
        changed.send_replace(());
        drop(released);
        Some(conclusion)
    }

    fn record_admission(
        &self,
        statement: StatementToken,
        admission: crate::cancellation::deadlines::StatementObservation,
    ) -> bool {
        let state = self.lock();
        let Some(session) = state.sessions.get(&statement.session().key()) else {
            return false;
        };
        let crate::session_control::SessionOrigin::ClientStatement(query) = &session.origin;
        let Some(query) = state.client_queries.active.get(query) else {
            return false;
        };
        query.statement == Some(statement) && query.registration.0.admission.set(admission).is_ok()
    }

    fn record_client_query_event(
        &self,
        statement: StatementToken,
        event: ClientQueryEvent,
        time: ClientQueryTime,
    ) -> bool {
        let mut state = self.lock();
        let state = &mut *state;
        let Some(session) = state.sessions.get(&statement.session().key()) else {
            return false;
        };
        if session
            .active
            .as_ref()
            .is_none_or(|active| active.generation != statement.generation())
        {
            return false;
        }
        let crate::session_control::SessionOrigin::ClientStatement(query) = &session.origin;
        let Some(query) = state.client_queries.active.get_mut(query) else {
            return false;
        };
        query.statement == Some(statement) && query.events.record(event, time)
    }

    fn request_query_cancellation(
        &self,
        expected: &ClientQueryText,
        request: ManagementCancellationRequest,
        now: ClientQueryTime,
    ) -> Result<Option<Arc<ManagementCancellationReceipt>>, KillClientQueryError> {
        let target = expected.as_str();
        let state = self.lock();
        let (user, reason) = match &request {
            ManagementCancellationRequest::SqlKill { requester, .. } => {
                let requester_entry = state
                    .sessions
                    .get(&requester.key())
                    .filter(|entry| !entry.unregister_pending && entry.active.is_some())
                    .ok_or(KillClientQueryError::UnknownRequester)?;
                (
                    Arc::clone(requester_entry.identity.user()),
                    QueryCancellationReason::ExplicitKill {
                        requester_session: requester.key(),
                    },
                )
            }
            ManagementCancellationRequest::Cancel { user } => (
                Arc::clone(user),
                QueryCancellationReason::ClientCancelRequested,
            ),
            ManagementCancellationRequest::Kill { user, .. } => {
                // The Work stop is session-independent. The original receipt
                // below owns the administrative cause and full message.
                (
                    Arc::clone(user),
                    QueryCancellationReason::ExecutionCancellationRequested,
                )
            }
        };
        let queries = &state.client_queries;
        let Some(live) = queries.active.get(target) else {
            let historical = queries
                .history
                .get_live(target, now.monotonic)
                .ok_or(KillClientQueryError::NotFound)?;
            return if Arc::ptr_eq(&expected.0, &historical.id.0) {
                Err(KillClientQueryError::NotRunning)
            } else {
                Err(KillClientQueryError::NotFound)
            };
        };
        if !Arc::ptr_eq(&expected.0, &live.id.0) {
            return Err(KillClientQueryError::NotFound);
        }
        // A live target may already have a winner. A management request is
        // still accepted, but only the winner can publish a receipt. The SQL
        // procedure requires a winning receipt to report success.
        if live.registration.0.success_sealed.load(Ordering::Acquire)
            || live.registration.0.cancellation.get().is_some()
        {
            return Ok(None);
        }
        let mut pending = None;
        let cut = if let Some(statement) = live.statement {
            let Some(active) = state
                .sessions
                .get(&statement.session().key())
                .and_then(|session| session.active.as_ref())
                .filter(|active| {
                    active.generation == statement.generation() && !active.success_visibility_sealed
                })
            else {
                return Ok(None);
            };
            if !matches!(
                active.cancellation,
                ActiveStatementCancellation::Governed(_)
            ) {
                return Ok(None);
            }
            let cancellation = active.cancellation.clone();
            match cancellation.record(reason) {
                QueryCancelOutcome::Requested => pending = Some(cancellation),
                QueryCancelOutcome::Failed(error) => return Err(KillClientQueryError::Work(error)),
                _ => {
                    drop(state);
                    cancellation.notify();
                    return Ok(None);
                }
            }
            ManagementCancellationCut::Statement(statement)
        } else if live.claimed.is_some() {
            ManagementCancellationCut::Claimed
        } else {
            ManagementCancellationCut::Registered
        };
        let receipt = Arc::new(ManagementCancellationReceipt {
            request,
            user,
            query: live.registration.id().clone(),
            cut,
        });
        let registration = live.registration.clone();
        registration.record_cancellation(ClientQueryCancellation::Management(Arc::clone(&receipt)));
        drop(state);
        registration.notify_cancellation();
        if let Some(cancellation) = pending {
            cancellation.notify();
        }
        Ok(Some(receipt))
    }

    fn observe_client_query(
        &self,
        expected: &ClientQueryText,
        columns: ClientQueryColumns,
        now: ClientQueryTime,
    ) -> Option<ClientQueryObservation> {
        let state = self.lock();
        let queries = &state.client_queries;
        if let Some(live) = queries.active.get(expected.as_str()) {
            return (live.created.monotonic <= now.monotonic
                && Arc::ptr_eq(&expected.0, &live.id.0))
            .then(|| live.observe(columns, now));
        }
        queries
            .history
            .get_live(expected.as_str(), now.monotonic)
            .filter(|row| Arc::ptr_eq(&expected.0, &row.id.0))
            .map(|row| row.observe(columns, now))
    }

    fn query_owner(
        &self,
        id: &str,
        now: ClientQueryTime,
    ) -> Option<(ClientQueryText, ClientQueryText)> {
        let state = self.lock();
        let queries = &state.client_queries;
        if let Some(query) = queries.active.get(id) {
            return (query.created.monotonic <= now.monotonic)
                .then(|| (query.id.clone(), query.user.clone()));
        }
        queries
            .history
            .get_live(id, now.monotonic)
            .map(|row| (row.id.clone(), row.user.clone()))
    }

    fn next_query_owner(
        &self,
        after: Option<&str>,
        now: ClientQueryTime,
    ) -> Option<(ClientQueryText, ClientQueryText)> {
        let state = self.lock();
        let queries = &state.client_queries;
        let range = (
            after.map_or(Bound::Unbounded, Bound::Excluded),
            Bound::Unbounded,
        );
        let live = queries
            .active
            .range::<str, _>(range)
            .find(|(_, query)| query.created.monotonic <= now.monotonic);
        let recent = queries.history.next(after, now.monotonic);
        match (live, recent) {
            (Some((key, live)), Some(row)) if key.as_str() < row.id.as_str() => {
                Some((live.id.clone(), live.user.clone()))
            }
            (_, Some(row)) => Some((row.id.clone(), row.user.clone())),
            (Some((_, live)), None) => Some((live.id.clone(), live.user.clone())),
            _ => None,
        }
    }

    fn observe_client_query_detail(
        &self,
        expected: &ClientQueryText,
        pruned: bool,
        now: ClientQueryTime,
    ) -> ClientQueryDetailLookup {
        const COLUMNS: ClientQueryColumns = ClientQueryColumns {
            user: false,
            source: false,
            query: true,
        };
        let state = self.lock();
        let queries = &state.client_queries;
        if let Some(live) = queries.active.get(expected.as_str()) {
            if live.created.monotonic > now.monotonic {
                return ClientQueryDetailLookup::Missing;
            }
            if !Arc::ptr_eq(&expected.0, &live.id.0) {
                return ClientQueryDetailLookup::Missing;
            }
            let execution = live.registration.0.execution.upgrade();
            let (snapshot, attempts, storage_unavailable) = execution.as_ref().map_or_else(
                || (StatementExecutionSnapshot::default(), Box::default(), true),
                |execution| execution.detail_observation(pruned),
            );
            let admission = live
                .registration
                .0
                .admission
                .get()
                .map(|a| a.admission.clone());
            let mut detail = ClientQueryDetail {
                process: self.process,
                current_group: None,
                failure_message: None,
                facts: Arc::clone(&live.facts),
                observation: live.observe(COLUMNS, now),
                elapsed: now
                    .monotonic
                    .saturating_duration_since(live.created.monotonic),
                execution: snapshot,
                attempts,
                pruned_output_stage: None,
                optimizer_rules: match &live.decision {
                    Some(decision) if !pruned => {
                        let mut rules = decision.rule_summaries();
                        rules.truncate(queries.history.reported_rule_stats_limit());
                        rules
                    }
                    _ => Vec::new(),
                },
                pruned,
                storage_unavailable,
            };
            drop(state);
            detail.current_group = admission.and_then(|a| a.active_path());
            return ClientQueryDetailLookup::Found(detail);
        }
        let Some(row) = queries.history.get_live(expected.as_str(), now.monotonic) else {
            return ClientQueryDetailLookup::Missing;
        };
        if !Arc::ptr_eq(&expected.0, &row.id.0) {
            return ClientQueryDetailLookup::Missing;
        }
        ClientQueryDetailLookup::Found(row.detail(
            self.process,
            COLUMNS,
            now,
            pruned,
            queries.history.reported_rule_stats_limit(),
        ))
    }

    fn describe_client_query(
        &self,
        expected: &ClientQueryText,
        now: ClientQueryTime,
    ) -> Option<ClientQueryDescription> {
        self.read_client_query(expected, false, now)
            .map(|(description, _)| description)
    }

    fn describe_client_query_output(
        &self,
        expected: &ClientQueryText,
        now: ClientQueryTime,
    ) -> Option<(ClientQueryDescription, Option<StatementDetailAttempt>)> {
        self.read_client_query(expected, true, now)
    }

    fn executing_client_queries(
        &self,
        executions: &BTreeSet<QueryId>,
    ) -> Vec<(QueryId, ClientQueryText)> {
        let live = self
            .lock()
            .client_queries
            .active
            .values()
            .map(|live| (live.id.clone(), live.registration.0.execution.clone()))
            .collect::<Vec<_>>();
        live.into_iter()
            .flat_map(|(id, execution)| {
                execution
                    .upgrade()
                    .into_iter()
                    .flat_map(|execution| execution.queries())
                    .filter(|query| executions.contains(query))
                    .map(move |query| (query, id.clone()))
            })
            .collect()
    }

    fn subscribe_client_query_history(&self) -> tokio::sync::watch::Receiver<Option<Instant>> {
        self.lock().client_queries.history.subscribe()
    }

    fn client_query_summary(&self) -> ClientQuerySummary {
        self.lock().client_queries.summary()
    }

    fn client_query_history_status(&self) -> ClientQueryHistoryStatus {
        self.lock().client_queries.history.status()
    }

    fn evict_client_query_history(&self, now: Instant) -> ClientQueryHistoryStatus {
        let released = self.lock().client_queries.history.evict_expired(now);
        drop(released);
        self.client_query_history_status()
    }
}

#[cfg(test)]
mod tests;
