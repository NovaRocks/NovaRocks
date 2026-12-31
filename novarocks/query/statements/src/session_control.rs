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

//! Query-application session cancellation control contract.

use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Weak},
    time::Duration,
};

mod statement_action;
pub(crate) use statement_action::StatementProgressCursor;
pub use statement_action::{
    GovernedStatementAction, GovernedStatementResidual, ResidualDisposition,
    StatementActionAttempt, StatementActionFailure, StatementActionReady, StatementActionReceipt,
    StatementActionValue, StatementActionWaitError, StatementActionWaiter,
    StatementCommandCompletion, StatementCommandRowCount, StatementCompletionProjection,
};
#[doc(hidden)]
pub use statement_action::{StatementActionSource, StatementProgressSlot};
use tokio::time::Instant;

use crate::cancellation::deadlines::{
    CancellationReceipt, CancellationView, StatementContext, StatementService,
};
use crate::cancellation::{
    CommandStart, QueryCancellationReason, QueryCancellationSource, QueryCancellationView,
    governed_timeout_ms,
};
use crate::identity::StatementIdentity;
use crate::query_control::{
    ClientQueryCancellation, ClientQueryClaim, ClientQueryColumns, ClientQueryConclusion,
    ClientQueryDescription, ClientQueryDetailLookup, ClientQueryEvent, ClientQueryHistoryStatus,
    ClientQueryLifecyclePort, ClientQueryObservation, ClientQueryRegistration, ClientQueryStart,
    ClientQuerySummary, ClientQueryText, ClientQueryTime, KillClientQueryError,
    ManagementCancellationReceipt, ManagementCancellationRequest, VisibleQuery,
};
use crate::statement_error::StatementError;
use novarocks_query_admission::UsageSource;
use novarocks_query_admission::{
    CancellationReason, ResourceGroup, StatementPlace, StatementScheduling,
};
use novarocks_query_results::{
    ResultClosingCut, ResultWindowAlias, ResultWindowClass, ResultWindowGrant,
};
use novarocks_resource_group_types::QueryPriority;

/// Query-application identity, never reused during this control owner's lifetime.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ClientSessionKey(std::num::NonZeroU64);

impl ClientSessionKey {
    pub const fn new(value: u64) -> Option<Self> {
        match std::num::NonZeroU64::new(value) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }
    pub const fn get(self) -> u64 {
        self.0.get()
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct ClientQueryId(pub(crate) Box<str>);
impl ClientQueryId {
    /// Validate the identity shape minted by Query Application at external boundaries.
    pub fn parse(value: &str) -> Result<Self, String> {
        let valid = value.len() == 27
            && value.bytes().enumerate().all(|(index, byte)| match index {
                8 | 15 | 21 => byte == b'_',
                22..=26 => byte.is_ascii_lowercase() || byte.is_ascii_digit(),
                _ => byte.is_ascii_digit(),
            });
        if !valid {
            return Err("invalid client query id shape".into());
        }
        Ok(Self(value.into()))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}
impl std::borrow::Borrow<str> for ClientQueryId {
    fn borrow(&self) -> &str {
        self.as_str()
    }
}
impl std::fmt::Display for ClientQueryId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SessionOrigin {
    ClientStatement(ClientQueryId),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SessionIdentity {
    origin: SessionOrigin,
    statement: Arc<StatementIdentity>,
}

impl SessionIdentity {
    pub fn client_statement(query: ClientQueryId, statement: Arc<StatementIdentity>) -> Self {
        Self {
            origin: SessionOrigin::ClientStatement(query),
            statement,
        }
    }
    pub fn origin(&self) -> &SessionOrigin {
        &self.origin
    }
    pub fn statement(&self) -> &Arc<StatementIdentity> {
        &self.statement
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct SessionToken {
    key: ClientSessionKey,
}
impl SessionToken {
    pub const fn new(key: ClientSessionKey) -> Self {
        Self { key }
    }
    pub const fn key(self) -> ClientSessionKey {
        self.key
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct StatementToken {
    session: SessionToken,
    generation: u64,
}

impl StatementToken {
    pub const fn new(session: SessionToken, generation: u64) -> Self {
        Self {
            session,
            generation,
        }
    }

    pub const fn session(self) -> SessionToken {
        self.session
    }

    pub const fn generation(self) -> u64 {
        self.generation
    }
}

#[derive(Clone)]
pub struct StatementRegistration {
    token: StatementToken,
    cancellation: QueryCancellationView,
}

impl StatementRegistration {
    pub fn new(token: StatementToken, cancellation: QueryCancellationView) -> Self {
        Self {
            token,
            cancellation,
        }
    }

    pub const fn token(&self) -> StatementToken {
        self.token
    }

    pub fn cancellation(&self) -> &QueryCancellationView {
        &self.cancellation
    }
}

#[derive(Clone)]
pub struct GovernedStatementCancellation {
    requester: crate::cancellation::deadlines::StatementContext,
    view: CancellationView,
    first_query_reason: Arc<std::sync::Mutex<Option<QueryCancellationReason>>>,
}

impl GovernedStatementCancellation {
    fn new(original: &StatementContext) -> Self {
        Self {
            requester: original.clone(),
            view: original.cancellation(),
            first_query_reason: Arc::new(std::sync::Mutex::new(None)),
        }
    }

    pub fn requester(&self) -> &crate::cancellation::deadlines::StatementContext {
        &self.requester
    }

    pub fn view(&self) -> &CancellationView {
        &self.view
    }

    pub fn remember_query_reason(&self, reason: QueryCancellationReason) {
        let mut first = self
            .first_query_reason
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if first.is_none() {
            *first = Some(reason);
        }
    }

    pub fn first_query_reason(&self) -> Option<QueryCancellationReason> {
        self.first_query_reason
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

#[derive(Clone)]
pub struct GovernedStatementRegistration {
    pub(crate) decision: Arc<crate::cancellation::StatementDecision>,
    client_settles: bool,
}

impl GovernedStatementRegistration {
    pub(crate) fn new(
        decision: Arc<crate::cancellation::StatementDecision>,
        client_settles: bool,
    ) -> Self {
        Self {
            decision,
            client_settles,
        }
    }

    pub fn token(&self) -> StatementToken {
        self.decision.token()
    }

    pub fn cancellation(&self) -> &CancellationView {
        self.decision.cancellation()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QueryControlError {
    SessionIdentityExhausted,
    ClientQueryIdInUse,
    Draining,
    ClientQueryCancelled,
    ClientQueryLifecycleUnavailable,
    UnknownSession,
    StaleSession,
    StatementBusy,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QueryCancelOutcome {
    Requested,
    AlreadyRequested(QueryCancellationReason),
    Failed(StatementError),
    NoActiveStatement,
    UnknownSession,
    PermissionDenied,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StatementFinishOutcome {
    Completed,
    Cancelled(QueryCancellationReason),
    Stale,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum GovernedStatementFinishOutcome {
    Completed,
    ProtocolFailed,
    Cancelled(CancellationReason),
    Stale,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum GovernedStatementVisibilitySealOutcome {
    Sealed,
    Failed,
    Cancelled(CancellationReason),
    Stale,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum GovernedQueryStatementBeginError {
    Admission(StatementError),
    QueryControl(QueryControlError),
}

impl std::fmt::Display for GovernedQueryStatementBeginError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Admission(error) => write!(f, "admit governed query statement: {error}"),
            Self::QueryControl(error) => {
                write!(f, "register governed query statement generation: {error:?}")
            }
        }
    }
}

impl std::error::Error for GovernedQueryStatementBeginError {}

#[doc(hidden)]
pub enum StatementCutTarget<'a> {
    Exact(Option<&'a Arc<StatementActionSource>>),
    Command,
}

#[doc(hidden)]
pub struct StatementCutReceipt {
    pub cut: crate::cancellation::StatementCut,
    pub source: Option<Arc<StatementActionSource>>,
}

pub trait QueryControlPort: Send + Sync + 'static {
    fn termination_timeout(&self) -> std::time::Duration;
    fn cut_statement(
        &self,
        decision: &Arc<crate::cancellation::StatementDecision>,
        target: StatementCutTarget<'_>,
    ) -> Option<StatementCutReceipt>;

    #[doc(hidden)]
    fn client_query_lifecycle(&self) -> Option<&dyn ClientQueryLifecyclePort> {
        None
    }

    fn mint_client_query_id(&self) -> ClientQueryId;
    fn register_session(
        &self,
        identity: SessionIdentity,
    ) -> Result<SessionToken, QueryControlError>;
    fn unregister_session(&self, token: SessionToken);
    fn begin_statement(
        &self,
        session: SessionToken,
    ) -> Result<StatementRegistration, QueryControlError>;
    fn begin_statement_with_cancellation(
        &self,
        session: SessionToken,
        _cancellation: QueryCancellationSource,
    ) -> Result<StatementRegistration, QueryControlError> {
        self.begin_statement(session)
    }
    fn begin_statement_with_governed_cancellation(
        &self,
        session: SessionToken,
        cancellation: GovernedStatementCancellation,
        timeout_ms: Option<u64>,
        statement_text: Option<Arc<str>>,
    ) -> Result<GovernedStatementRegistration, QueryControlError>;
    fn finish_statement(&self, statement: StatementToken) -> StatementFinishOutcome;
    fn finish_governed_statement(
        &self,
        statement: StatementToken,
    ) -> GovernedStatementFinishOutcome;
    fn seal_governed_statement_visibility(
        &self,
        statement: StatementToken,
    ) -> GovernedStatementVisibilitySealOutcome;
    /// Internal same-source dispatch for the original SQL action's poll loan.
    #[doc(hidden)]
    fn seal_governed_statement_action_visibility(
        &self,
        request: &StatementActionVisibilityRequest<'_>,
    ) -> GovernedStatementVisibilitySealOutcome;
    fn fail_governed_statement(&self, statement: StatementToken) -> GovernedStatementFinishOutcome;
    fn cancel_governed_statement(
        &self,
        statement: StatementToken,
        reason: CancellationReason,
    ) -> Result<Option<CancellationReceipt>, StatementError> {
        self.cancel_governed_statement_guarded(statement, reason, None)
    }
    fn cancel_governed_statement_guarded(
        &self,
        statement: StatementToken,
        reason: CancellationReason,
        guard: Option<StatementRequestGuard<'_>>,
    ) -> Result<Option<CancellationReceipt>, StatementError>;
    fn cancel_session_statement(
        &self,
        session: SessionToken,
        reason: QueryCancellationReason,
    ) -> QueryCancelOutcome;
    fn cancel_all(&self, reason: QueryCancellationReason);

    /// Composition installs one original supervisor before publishing actions.
    fn attach_statement_progress(
        &self,
        _slot: &Arc<StatementProgressSlot>,
    ) -> Result<(), QueryControlError> {
        Err(QueryControlError::UnknownSession)
    }
    fn statement_progress_slot(&self) -> Option<Arc<StatementProgressSlot>> {
        None
    }
    fn publish_statement_action_in(
        &self,
        _owner: &mut Option<GovernedQueryStatementOwner>,
        _action: &mut Option<Box<dyn GovernedStatementAction>>,
        _source: &Arc<StatementActionSource>,
    ) -> Result<(), QueryControlError> {
        Err(QueryControlError::UnknownSession)
    }
    fn next_statement_action(
        &self,
        _after: Option<usize>,
    ) -> Option<(usize, Arc<StatementActionSource>)> {
        None
    }
    fn retire_statement_action_source(&self, _source: &Arc<StatementActionSource>) -> bool {
        false
    }
    fn detach_statement_action(
        &self,
        _token: StatementToken,
        _source: &Arc<StatementActionSource>,
    ) -> bool {
        false
    }
    fn settle_statement_action_silent(
        &self,
        _token: StatementToken,
        _source: &Arc<StatementActionSource>,
    ) -> bool {
        false
    }
    fn close_statement_actions(&self) {}
    fn has_statement_actions(&self) -> bool {
        false
    }
    fn statement_action_failure(&self) -> Option<Arc<StatementActionFailure>> {
        None
    }
}

/// Read-only reporting to the original statement generation. A compiler
/// continuation can hold this without retaining its controlling Action.
pub struct ClientQueryTiming {
    port: Weak<dyn QueryControlPort>,
    statement: StatementToken,
}

impl ClientQueryTiming {
    pub fn record(&self, event: ClientQueryEvent, time: ClientQueryTime) {
        if let Some(port) = self.port.upgrade()
            && let Some(lifecycle) = port.client_query_lifecycle()
        {
            lifecycle.record_client_query_event(self.statement, event, time);
        }
    }
}

#[cfg(novarocks_dev_controls)]
type AdmissionObserver = Arc<dyn Fn(&crate::cancellation::StatementDecision, &str) + Send + Sync>;

#[derive(Clone)]
pub struct QueryControlService {
    #[cfg(novarocks_dev_controls)]
    admission_observer: Option<AdmissionObserver>,
    reclaimer: Option<Arc<dyn crate::reclaim::QueryReclaimer>>,
    port: Arc<dyn QueryControlPort>,
}

pub enum QueryViewLookup {
    Visible(VisibleQuery),
    Forbidden,
    Missing,
}

/// A single checked request for the original registration. A target may finish
/// or leave history while authorization or the final command stage waits.
pub struct AuthorizedQueryCancellation {
    target: ClientQueryText,
    request: ManagementCancellationRequest,
}

impl QueryControlService {
    pub fn termination_timeout(&self) -> std::time::Duration {
        self.port.termination_timeout()
    }

    pub fn new(port: Arc<dyn QueryControlPort>) -> Self {
        Self {
            port,
            reclaimer: None,
            #[cfg(novarocks_dev_controls)]
            admission_observer: None,
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub fn with_admission_observer(mut self, observer: AdmissionObserver) -> Self {
        self.admission_observer = Some(observer);
        self
    }

    pub fn with_reclaimer(mut self, reclaimer: Arc<dyn crate::reclaim::QueryReclaimer>) -> Self {
        self.reclaimer = Some(reclaimer);
        self
    }

    pub fn reclaimer(&self) -> Option<&Arc<dyn crate::reclaim::QueryReclaimer>> {
        self.reclaimer.as_ref()
    }

    /// The command observer calls this after selecting its terminal cause.
    /// An action, if installed, still owns its own registration.
    pub fn command_joined(&self, decision: &crate::cancellation::StatementDecision) {
        if let Some(client_settles) = decision.joined() {
            if !client_settles {
                decision.freeze_silent();
                decision.publish_settlement();
            }
            let _ = self.port.fail_governed_statement(decision.token());
        }
    }

    /// Remove only the same registered generation. A source caller retains
    /// its original Arc and owns cleanup if and only if the cut wins.
    pub fn cut_statement(
        &self,
        decision: &Arc<crate::cancellation::StatementDecision>,
        source: Option<&Arc<StatementActionSource>>,
    ) -> Option<crate::cancellation::StatementCut> {
        self.port
            .cut_statement(decision, StatementCutTarget::Exact(source))
            .map(|receipt| receipt.cut)
    }

    /// Transfer the bound source together with the command's original Join.
    pub fn cut_command(
        &self,
        decision: &Arc<crate::cancellation::StatementDecision>,
    ) -> Option<(
        crate::cancellation::StatementCut,
        Option<crate::reclaim::RemainingQueryWork>,
    )> {
        let receipt = self
            .port
            .cut_statement(decision, StatementCutTarget::Command)?;
        let work = receipt.source.map(|source| source.cleanup(self.clone()));
        Some((receipt.cut, work))
    }

    pub fn mint_client_query_id(&self) -> ClientQueryId {
        self.port.mint_client_query_id()
    }

    pub fn register_session(
        &self,
        identity: SessionIdentity,
    ) -> Result<QuerySessionLease, QueryControlError> {
        let token = self.port.register_session(identity)?;
        Ok(self.lease_session(token))
    }

    pub fn register_claimed_session(
        &self,
        identity: SessionIdentity,
        claim: ClientQueryClaim,
    ) -> Result<QuerySessionLease, QueryControlError> {
        let token = self
            .client_query_lifecycle()?
            .register_claimed_session(identity, claim)?;
        Ok(self.lease_session(token))
    }

    fn lease_session(&self, token: SessionToken) -> QuerySessionLease {
        QuerySessionLease {
            service: self.clone(),
            token,
            released: false,
        }
    }

    fn client_query_lifecycle(&self) -> Result<&dyn ClientQueryLifecyclePort, QueryControlError> {
        self.port
            .client_query_lifecycle()
            .ok_or(QueryControlError::ClientQueryLifecycleUnavailable)
    }

    /// What the optimizer rules of this process cost since startup.
    pub fn optimizer_rule_totals(
        &self,
    ) -> Result<&crate::optimizer_rules::OptimizerRuleTotals, QueryControlError> {
        Ok(self.client_query_lifecycle()?.optimizer_rule_totals())
    }

    pub fn statement_execution_writer(
        &self,
        statement: StatementToken,
    ) -> Option<crate::query_control::StatementExecutionWriter> {
        self.client_query_lifecycle()
            .ok()?
            .statement_execution_writer(statement)
    }

    pub fn register_client_query(
        &self,
        id: ClientQueryId,
        statement: Arc<StatementIdentity>,
        submission: crate::query_control::ClientQuerySubmission,
        text: Option<&ClientQueryText>,
        time: ClientQueryTime,
    ) -> Result<ClientQueryRegistration, QueryControlError> {
        self.client_query_lifecycle()?
            .register_client_query(id, statement, submission, text, time)
    }

    pub fn withdraw_client_query(&self, registration: &ClientQueryRegistration) -> bool {
        self.client_query_lifecycle()
            .is_ok_and(|lifecycle| lifecycle.withdraw_client_query(registration))
    }

    pub fn claim_client_query(
        &self,
        registration: &ClientQueryRegistration,
        time: ClientQueryTime,
    ) -> ClientQueryStart {
        self.client_query_lifecycle()
            .map_or(ClientQueryStart::Unavailable, |lifecycle| {
                lifecycle.claim_client_query(registration, time)
            })
    }

    pub fn touch_client_query(
        &self,
        registration: &ClientQueryRegistration,
        time: ClientQueryTime,
    ) {
        if let Ok(lifecycle) = self.client_query_lifecycle() {
            lifecycle.touch_client_query(registration, time);
        }
    }

    /// Only interrupt the statement named by the original registration.
    pub fn interrupt_client_statement(
        &self,
        registration: &ClientQueryRegistration,
        reason: CancellationReason,
    ) {
        if let Some(decision) = registration.decision() {
            let _ = self
                .port
                .cancel_governed_statement(decision.token(), reason);
        }
    }

    pub fn request_unstarted_client_cancel(
        &self,
        registration: &ClientQueryRegistration,
        reason: QueryCancellationReason,
    ) -> bool {
        self.client_query_lifecycle()
            .is_ok_and(|lifecycle| lifecycle.request_unstarted_client_cancel(registration, reason))
    }

    pub fn client_query_cancellation(
        &self,
        registration: &ClientQueryRegistration,
    ) -> Option<ClientQueryCancellation> {
        self.client_query_lifecycle()
            .ok()?
            .client_query_cancellation(registration)
    }

    pub fn settle_client_query(
        &self,
        registration: &ClientQueryRegistration,
        proposed: ClientQueryConclusion,
        time: ClientQueryTime,
    ) -> Option<ClientQueryConclusion> {
        self.client_query_lifecycle()
            .ok()?
            .settle_client_query(registration, proposed, time)
    }

    pub fn record_client_query_event(
        &self,
        statement: StatementToken,
        event: ClientQueryEvent,
        time: ClientQueryTime,
    ) -> bool {
        self.client_query_lifecycle()
            .is_ok_and(|lifecycle| lifecycle.record_client_query_event(statement, event, time))
    }

    pub async fn authorize_query_cancellation(
        &self,
        access: &novarocks_access_control::StatementAccess,
        target: &str,
        request: ManagementCancellationRequest,
        now: ClientQueryTime,
    ) -> Result<AuthorizedQueryCancellation, KillClientQueryError> {
        use novarocks_access_control::{AccessError, SystemAction};
        if target.is_empty()
            || !target
                .bytes()
                .all(|byte| byte == b'_' || byte.is_ascii_lowercase() || byte.is_ascii_digit())
        {
            return Err(KillClientQueryError::InvalidId);
        }
        let lifecycle = self
            .client_query_lifecycle()
            .map_err(|_| KillClientQueryError::UnknownRequester)?;
        let (target, owner) = lifecycle
            .query_owner(target, now)
            .ok_or(KillClientQueryError::NotFound)?;
        if owner.as_str() != access.subject.user().as_ref() {
            access
                .check_system(SystemAction::KillQueryOwnedBy(owner.as_str().into()))
                .await
                .map_err(|e| match e {
                    AccessError::Denied(_) => KillClientQueryError::PermissionDenied,
                    other => KillClientQueryError::Authorization(other),
                })?;
        }
        Ok(AuthorizedQueryCancellation { target, request })
    }

    pub fn cancel_authorized_query(
        &self,
        authorized: AuthorizedQueryCancellation,
        now: ClientQueryTime,
    ) -> Result<Option<Arc<ManagementCancellationReceipt>>, KillClientQueryError> {
        self.client_query_lifecycle()
            .map_err(|_| KillClientQueryError::UnknownRequester)?
            .request_query_cancellation(&authorized.target, authorized.request, now)
    }

    pub async fn visible_query_detail(
        &self,
        access: &novarocks_access_control::StatementAccess,
        id: &str,
        pruned: bool,
        now: ClientQueryTime,
    ) -> novarocks_access_control::AccessResult<ClientQueryDetailLookup> {
        let target = match self.authorize_query_view(access, id, now).await? {
            QueryViewLookup::Visible(target) => target,
            QueryViewLookup::Forbidden => return Ok(ClientQueryDetailLookup::Forbidden),
            QueryViewLookup::Missing => return Ok(ClientQueryDetailLookup::Missing),
        };
        Ok(self.readable_queries()?.observe_client_query_detail(
            &target.0,
            pruned,
            ClientQueryTime::now(),
        ))
    }

    fn readable_queries(
        &self,
    ) -> novarocks_access_control::AccessResult<&dyn ClientQueryLifecyclePort> {
        self.client_query_lifecycle().map_err(|_| {
            novarocks_access_control::AccessError::SourceUnavailable(
                "Query control unavailable".into(),
            )
        })
    }

    /// Whether this viewer may see the query registered under this ID.
    pub async fn authorize_query_view(
        &self,
        access: &novarocks_access_control::StatementAccess,
        id: &str,
        now: ClientQueryTime,
    ) -> novarocks_access_control::AccessResult<QueryViewLookup> {
        use novarocks_access_control::{AccessError, SystemAction};
        let Some((target, owner)) = self.readable_queries()?.query_owner(id, now) else {
            return Ok(QueryViewLookup::Missing);
        };
        if owner.as_str() != access.subject.user().as_ref() {
            match access
                .check_system(SystemAction::ViewQueryOwnedBy(owner.as_str().into()))
                .await
            {
                Err(AccessError::Denied(_)) => return Ok(QueryViewLookup::Forbidden),
                outcome => outcome?,
            }
        }
        Ok(QueryViewLookup::Visible(VisibleQuery(target)))
    }

    /// Absent once the original registration has left history.
    pub fn describe_query(
        &self,
        target: &VisibleQuery,
        now: ClientQueryTime,
    ) -> Option<ClientQueryDescription> {
        self.client_query_lifecycle()
            .ok()?
            .describe_client_query(&target.0, now)
    }

    /// One reading of the query together with its current output graph.
    pub fn describe_query_output(
        &self,
        target: &VisibleQuery,
        now: ClientQueryTime,
    ) -> Option<(
        ClientQueryDescription,
        Option<crate::query_control::StatementDetailAttempt>,
    )> {
        self.client_query_lifecycle()
            .ok()?
            .describe_client_query_output(&target.0, now)
    }

    /// The cursor is the last scanned id, even if every row was filtered.
    /// Never retain SQL or execution details while a policy decision is pending.
    pub async fn visible_client_queries(
        &self,
        access: &novarocks_access_control::StatementAccess,
        ids: Option<&std::collections::BTreeSet<String>>,
        after: Option<&str>,
        limit: usize,
        columns: ClientQueryColumns,
        now: ClientQueryTime,
    ) -> novarocks_access_control::AccessResult<(Vec<ClientQueryObservation>, Option<String>)> {
        let (visible, cursor) = self.visible_queries(access, ids, after, limit, now).await?;
        let lifecycle = self.readable_queries()?;
        let rows = visible
            .iter()
            .filter_map(|target| lifecycle.observe_client_query(&target.0, columns, now))
            .collect();
        Ok((rows, cursor))
    }

    /// One batch of the queries registered by `now` that this viewer may see.
    /// It holds only their IDs while the policy decides. The cursor is the last
    /// scanned ID, even if every query was filtered.
    pub async fn visible_queries(
        &self,
        access: &novarocks_access_control::StatementAccess,
        ids: Option<&std::collections::BTreeSet<String>>,
        after: Option<&str>,
        limit: usize,
        now: ClientQueryTime,
    ) -> novarocks_access_control::AccessResult<(Vec<VisibleQuery>, Option<String>)> {
        use novarocks_access_control::Names;
        let lifecycle = self.readable_queries()?;
        let mut candidates = Vec::new();
        if let Some(ids) = ids {
            let start = after.map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded);
            candidates.extend(
                ids.range::<str, _>((start, std::ops::Bound::Unbounded))
                    .filter_map(|id| lifecycle.query_owner(id, now))
                    .take(limit),
            );
        } else {
            while candidates.len() < limit {
                let previous = candidates.last().map(|(id, _)| id.as_str()).or(after);
                let Some(row) = lifecycle.next_query_owner(previous, now) else {
                    break;
                };
                candidates.push(row);
            }
        }
        let cursor = candidates
            .last()
            .filter(|_| candidates.len() == limit)
            .map(|(id, _)| id.as_str().to_owned());
        let caller = access.subject.user().as_ref();
        let owners = candidates
            .iter()
            .map(|(_, owner)| owner.as_str())
            .filter(|&user| user != caller)
            .map(str::to_owned)
            .collect::<Names>();
        let visible = if owners.is_empty() {
            owners
        } else {
            access
                .policy
                .filter_view_query_owned_by(&access.subject, owners)
                .await?
        };
        let queries = candidates
            .into_iter()
            .filter(|(_, owner)| owner.as_str() == caller || visible.contains(owner.as_str()))
            .map(|(target, _)| VisibleQuery(target))
            .collect();
        Ok((queries, cursor))
    }

    /// The client query behind each execution, as far as this viewer may see it.
    pub async fn visible_executions(
        &self,
        access: &novarocks_access_control::StatementAccess,
        executions: &std::collections::BTreeSet<novarocks_execution_types::QueryId>,
        now: ClientQueryTime,
    ) -> novarocks_access_control::AccessResult<
        std::collections::BTreeMap<novarocks_execution_types::QueryId, String>,
    > {
        let running = self
            .readable_queries()?
            .executing_client_queries(executions);
        let ids = running
            .iter()
            .map(|(_, id)| id.as_str().to_owned())
            .collect::<std::collections::BTreeSet<_>>();
        let (visible, _) = self
            .visible_queries(access, Some(&ids), None, ids.len(), now)
            .await?;
        Ok(running
            .into_iter()
            .filter(|(_, id)| visible.iter().any(|query| query.0.as_str() == id.as_str()))
            .map(|(execution, id)| (execution, id.as_str().to_owned()))
            .collect())
    }

    pub fn subscribe_client_query_history(
        &self,
    ) -> Option<tokio::sync::watch::Receiver<Option<std::time::Instant>>> {
        Some(
            self.client_query_lifecycle()
                .ok()?
                .subscribe_client_query_history(),
        )
    }

    /// The process totals of client queries, read at one instant.
    pub fn client_query_summary(&self) -> Option<ClientQuerySummary> {
        Some(self.client_query_lifecycle().ok()?.client_query_summary())
    }

    pub fn client_query_history_status(&self) -> Option<ClientQueryHistoryStatus> {
        Some(
            self.client_query_lifecycle()
                .ok()?
                .client_query_history_status(),
        )
    }

    pub fn evict_client_query_history(&self, now: std::time::Instant) -> ClientQueryHistoryStatus {
        self.client_query_lifecycle().map_or_else(
            |_| ClientQueryHistoryStatus::default(),
            |lifecycle| lifecycle.evict_client_query_history(now),
        )
    }

    pub fn begin_statement(
        &self,
        session: SessionToken,
    ) -> Result<ActiveStatementLease, QueryControlError> {
        self.begin_statement_with_cancellation(session, QueryCancellationSource::new())
    }

    pub fn begin_statement_with_cancellation(
        &self,
        session: SessionToken,
        cancellation: QueryCancellationSource,
    ) -> Result<ActiveStatementLease, QueryControlError> {
        let registration = self
            .port
            .begin_statement_with_cancellation(session, cancellation)?;
        Ok(ActiveStatementLease {
            service: self.clone(),
            registration,
            finished: false,
        })
    }

    #[cfg(test)]
    pub fn begin_governed_query_statement(
        &self,
        session: SessionToken,
        admission: &StatementService,
        deadline: Option<Instant>,
        timeout_ms: Option<u64>,
        statement_text: Option<Arc<str>>,
    ) -> Result<GovernedQueryStatementOwner, GovernedQueryStatementBeginError> {
        use futures::FutureExt;
        self.begin_queued(
            session,
            admission,
            deadline,
            timeout_ms,
            statement_text,
            None,
            StatementScheduling::for_default_group(),
        )
        .now_or_never()
        .expect("fixture must provision an available query position")
    }

    /// Register protocol cancellation before awaiting the warehouse query
    /// queue. The registered generation owns the sole permit through
    /// protocol settlement, independently of the execution owner's location.
    pub async fn begin_queued_governed_query_statement(
        &self,
        session: SessionToken,
        admission: &StatementService,
        deadline: Option<Instant>,
        timeout_ms: Option<u64>,
        statement_text: Option<Arc<str>>,
    ) -> Result<GovernedQueryStatementOwner, GovernedQueryStatementBeginError> {
        self.begin_queued(
            session,
            admission,
            deadline,
            timeout_ms,
            statement_text,
            None,
            StatementScheduling::for_default_group(),
        )
        .await
    }

    /// Acquire the declared result custody with the query permit. Client and
    /// local results retain their original window. Internal statements retain
    /// the Root's actual byte budget; only a later computation takes a position.
    pub async fn begin_queued_governed_query_statement_with_result(
        &self,
        session: SessionToken,
        admission: &StatementService,
        deadline: Option<Instant>,
        timeout_ms: Option<u64>,
        statement_text: Option<Arc<str>>,
        class: ResultWindowClass,
        scheduling: StatementScheduling,
    ) -> Result<GovernedQueryStatementOwner, GovernedQueryStatementBeginError> {
        self.begin_queued(
            session,
            admission,
            deadline,
            timeout_ms,
            statement_text,
            Some(class),
            scheduling,
        )
        .await
    }

    async fn begin_queued(
        &self,
        session: SessionToken,
        admission: &StatementService,
        deadline: Option<Instant>,
        timeout_ms: Option<u64>,
        statement_text: Option<Arc<str>>,
        window: Option<ResultWindowClass>,
        scheduling: StatementScheduling,
    ) -> Result<GovernedQueryStatementOwner, GovernedQueryStatementBeginError> {
        let scope = admission.statement(deadline);
        let registration = self.register_query(&scope, session, timeout_ms, statement_text)?;
        let retention = (window == Some(ResultWindowClass::Internal))
            .then(|| StatementResultCapacity::RootRetention(scope.results().preparation()));
        let admitted = queue_original_query(
            &scope,
            window,
            scheduling,
            registration.decision.admission_usage(),
        );
        let queue = match admitted {
            Ok(value) => value,
            Err(error) => {
                let _ = self.port.fail_governed_statement(registration.token());
                return Err(GovernedQueryStatementBeginError::Admission(error));
            }
        };
        let grant = match queue.await {
            Ok(grant) => grant,
            Err(error) => {
                if matches!(error, StatementError::Cancelled(_)) {
                    let _ = self.port.finish_governed_statement(registration.token());
                } else {
                    let _ = self.port.fail_governed_statement(registration.token());
                }
                return Err(GovernedQueryStatementBeginError::Admission(error));
            }
        };
        let mut owner = self.own_registered_query(scope, registration);
        owner.result_window = grant
            .window
            .map(StatementResultCapacity::Window)
            .or(retention);
        self.record_client_query_event(
            owner.token(),
            ClientQueryEvent::Admitted,
            ClientQueryTime::now(),
        );
        Ok(owner)
    }

    /// Register the original query before the property preparation Action
    /// starts. Its Root may provide scalar storage while it is not queued.
    pub fn begin_governed_query_session_preparation(
        &self,
        session: SessionToken,
        admission: &StatementService,
        statement_text: Arc<str>,
        class: ResultWindowClass,
        group: ResourceGroup,
    ) -> Result<GovernedQueryStatementOwner, GovernedQueryStatementBeginError> {
        if class == ResultWindowClass::Closing {
            return Err(GovernedQueryStatementBeginError::Admission(
                StatementError::Conflict,
            ));
        }
        let scope = admission.prepare();
        let registration = self.register_query(&scope, session, None, Some(statement_text))?;
        let retention = scope.results().preparation();
        let mut owner = self.own_registered_query(scope, registration);
        owner.result_window = Some(StatementResultCapacity::RootRetention(retention));
        owner.session_query_admission = Some(SessionQueryAdmissionSlots {
            class,
            group: Some(group),
        });
        Ok(owner)
    }

    fn register_query(
        &self,
        scope: &StatementContext,
        session: SessionToken,
        timeout_ms: Option<u64>,
        statement_text: Option<Arc<str>>,
    ) -> Result<GovernedStatementRegistration, GovernedQueryStatementBeginError> {
        #[cfg(novarocks_dev_controls)]
        let original = statement_text.clone();
        let registration = self
            .port
            .begin_statement_with_governed_cancellation(
                session,
                GovernedStatementCancellation::new(scope),
                timeout_ms,
                statement_text,
            )
            .map_err(GovernedQueryStatementBeginError::QueryControl)?;
        if let Some(lifecycle) = self.port.client_query_lifecycle() {
            lifecycle.record_admission(registration.token(), scope.observation());
        }
        #[cfg(novarocks_dev_controls)]
        if let (Some(observe), Some(sql)) = (&self.admission_observer, original) {
            observe(&registration.decision, &sql);
        }
        Ok(registration)
    }

    fn own_registered_query(
        &self,
        scope: StatementContext,
        registration: GovernedStatementRegistration,
    ) -> GovernedQueryStatementOwner {
        GovernedQueryStatementOwner {
            memory_limits: None,
            service: GovernedControlLink::Strong(self.clone()),
            registration,
            execution_owner: Some(scope.clone()),
            scope,
            result_window: None,
            session_query_admission: None,
            accepted_delivery_cut: None,
            success_visibility_sealed: false,
            finished: false,
        }
    }

    #[cfg(test)]
    pub fn begin_governed_statement_with_result(
        &self,
        session: SessionToken,
        admission: &StatementService,
        deadline: Option<Instant>,
        timeout_ms: Option<u64>,
        statement_text: Option<Arc<str>>,
        window: ResultWindowClass,
    ) -> Result<GovernedQueryStatementOwner, GovernedQueryStatementBeginError> {
        use futures::FutureExt;
        self.begin_queued(
            session,
            admission,
            deadline,
            timeout_ms,
            statement_text,
            Some(window),
            StatementScheduling::for_default_group(),
        )
        .now_or_never()
        .expect("fixture must provision an available query position")
    }

    pub fn cancel_session_statement(
        &self,
        session: SessionToken,
        reason: QueryCancellationReason,
    ) -> QueryCancelOutcome {
        self.port.cancel_session_statement(session, reason)
    }

    pub fn cancel_all(&self, reason: QueryCancellationReason) {
        self.port.cancel_all(reason);
    }

    #[cfg(test)]
    #[allow(
        dead_code,
        reason = "Retained for staged query-execution contract and lifecycle integration."
    )]
    pub(crate) fn for_test() -> Self {
        Self::new(Arc::new(TestQueryControlPort))
    }
}

pub struct QuerySessionLease {
    service: QueryControlService,
    token: SessionToken,
    released: bool,
}

impl QuerySessionLease {
    pub const fn token(&self) -> SessionToken {
        self.token
    }

    pub fn release(mut self) {
        self.release_inner();
    }

    fn release_inner(&mut self) {
        if !self.released {
            self.service.port.unregister_session(self.token);
            self.released = true;
        }
    }
}

impl Drop for QuerySessionLease {
    fn drop(&mut self) {
        self.release_inner();
    }
}

pub struct ActiveStatementLease {
    service: QueryControlService,
    registration: StatementRegistration,
    finished: bool,
}

impl ActiveStatementLease {
    pub const fn token(&self) -> StatementToken {
        self.registration.token()
    }

    pub fn cancellation(&self) -> &QueryCancellationView {
        self.registration.cancellation()
    }

    pub fn finish(&mut self) -> StatementFinishOutcome {
        if self.finished {
            return StatementFinishOutcome::Stale;
        }
        self.finished = true;
        self.service
            .port
            .finish_statement(self.registration.token())
    }
}

impl Drop for ActiveStatementLease {
    fn drop(&mut self) {
        let _ = self.finish();
    }
}

/// Move-only owner spanning query admission, async execution start, and the
/// final protocol outcome. The business permit and statement generation remain
/// live after the execution owner is handed to the query application.
enum GovernedControlLink {
    Strong(QueryControlService),
    Stable(Weak<dyn QueryControlPort>),
}
impl GovernedControlLink {
    fn port(&self) -> Arc<dyn QueryControlPort> {
        match self {
            Self::Strong(service) => Arc::clone(&service.port),
            Self::Stable(port) => port
                .upgrade()
                .expect("original statement supervisor retains query control"),
        }
    }
}

/// A synchronous request borrowed only from the original SQL poll loan.
/// Read-only access serves the trusted control implementation; neither an
/// observer's Source alias nor a statement token can construct this request.
#[doc(hidden)]
pub struct StatementActionVisibilityRequest<'a> {
    statement: StatementToken,
    source: &'a Arc<StatementActionSource>,
}
impl StatementActionVisibilityRequest<'_> {
    pub fn statement(&self) -> StatementToken {
        self.statement
    }

    pub fn source(&self) -> &Arc<StatementActionSource> {
        self.source
    }
}

// This synchronous loan borrows the original owner's visibility fields. Its
// registered form also borrows the exact Source; a scope or token alone cannot
// construct it, and a public view cannot supply it.
struct StatementVisibilityLoan<'a> {
    service: &'a GovernedControlLink,
    token: StatementToken,
    source: Option<&'a Arc<StatementActionSource>>,
    finished: &'a bool,
    accepted_delivery_cut: &'a Option<ResultClosingCut>,
    cancellation: &'a CancellationView,
    success_visibility_sealed: &'a mut bool,
}
impl StatementVisibilityLoan<'_> {
    fn seal_success_visibility(&mut self) -> GovernedStatementVisibilitySealOutcome {
        if *self.finished {
            return GovernedStatementVisibilitySealOutcome::Stale;
        }
        match self.accepted_delivery_cut {
            Some(ResultClosingCut::OriginatingFailure) => {
                return GovernedStatementVisibilitySealOutcome::Failed;
            }
            Some(ResultClosingCut::AcceptedCancellation) => {
                return GovernedStatementVisibilitySealOutcome::Cancelled(
                    self.cancellation
                        .reason()
                        .expect("accepted cancellation cut retains its reason"),
                );
            }
            None => {}
        }
        if *self.success_visibility_sealed {
            return GovernedStatementVisibilitySealOutcome::Sealed;
        }
        let outcome = match self.source {
            Some(source) => self
                .service
                .port()
                .seal_governed_statement_action_visibility(&StatementActionVisibilityRequest {
                    statement: self.token,
                    source,
                }),
            None => self
                .service
                .port()
                .seal_governed_statement_visibility(self.token),
        };
        if outcome == GovernedStatementVisibilitySealOutcome::Sealed {
            *self.success_visibility_sealed = true;
        }
        outcome
    }
}

#[derive(Debug)]
pub enum SessionQueryAdmissionError {
    BindDeadline(StatementError),
    Queue(StatementError),
}

pub type SessionQueryAdmission =
    Pin<Box<dyn Future<Output = Result<QueuedQueryGrant, StatementError>> + Send>>;

/// The original queue return. Callers can only install it on the matching
/// statement before that Action derives its planning/runtime capabilities.
pub struct QueuedQueryGrant {
    place: Arc<StatementPlace>,
    window: Option<ResultWindowGrant>,
}

fn queue_original_query(
    scope: &StatementContext,
    class: Option<ResultWindowClass>,
    scheduling: StatementScheduling,
    usage: impl UsageSource + 'static,
) -> Result<SessionQueryAdmission, StatementError> {
    let pending = scope.submit(scheduling, class, usage)?;
    let place = scope.place().clone();
    Ok(Box::pin(async move {
        let window = pending.await?;
        Ok(QueuedQueryGrant { place, window })
    }))
}

struct SessionQueryAdmissionSlots {
    group: Option<ResourceGroup>,
    class: ResultWindowClass,
}

/// A synchronous borrow of one original action's existing root slots.
/// This view owns no Work, result alias, registration, permit or authority;
/// constructing it does not admit work.
/// The source author supplies its exact existing scope, owner slot and facts.
pub struct GovernedActionContext<'a> {
    memory_statement: Option<(&'a GovernedControlLink, StatementToken)>,
    memory_limits: Option<&'a mut Option<crate::sql::session::ClusterMemoryLimits>>,
    scope: &'a StatementContext,
    execution_owner: &'a mut Option<StatementContext>,
    cancellation: &'a CancellationView,
    timeout_ms: Option<u64>,
    result_window: Option<&'a ResultWindowAlias>,
    decision: Option<&'a Arc<crate::cancellation::StatementDecision>>,
    query_result: Option<&'a mut Option<StatementResultCapacity>>,
    session_query_admission: Option<&'a mut Option<SessionQueryAdmissionSlots>>,
    visibility: Option<StatementVisibilityLoan<'a>>,
}

impl<'a> GovernedActionContext<'a> {
    pub fn new(
        scope: &'a StatementContext,
        execution_owner: &'a mut Option<StatementContext>,
        cancellation: &'a CancellationView,
        timeout_ms: Option<u64>,
        result_window: Option<&'a ResultWindowAlias>,
    ) -> Self {
        Self {
            scope,
            execution_owner,
            cancellation,
            timeout_ms,
            result_window,
            memory_statement: None,
            memory_limits: None,
            decision: None,
            query_result: None,
            session_query_admission: None,
            visibility: None,
        }
    }

    pub fn freeze_memory_limits(&mut self, limits: crate::sql::session::ClusterMemoryLimits) {
        if let Some(slot) = self.memory_limits.as_deref_mut() {
            assert!(
                slot.replace(limits).is_none(),
                "statement limits already frozen"
            );
        }
    }

    pub fn memory_control(&self) -> Option<StatementMemoryControl> {
        let limits = self.memory_limits.as_deref().copied().flatten();
        let root = match self.memory_statement {
            Some((service, token)) => MemoryRoot::Statement(Arc::downgrade(&service.port()), token),
            None => MemoryRoot::Independent(self.scope.clone()),
        };
        Some(StatementMemoryControl {
            limits,
            root: Arc::new(root),
            cancellation: self.cancellation.clone(),
        })
    }

    pub fn decision(&self) -> Option<&Arc<crate::cancellation::StatementDecision>> {
        self.decision
    }

    pub fn query_cancellation(&self) -> QueryCancellationView {
        match self.decision {
            Some(decision) => {
                QueryCancellationView::for_statement(decision.clone(), self.timeout_ms)
            }
            None => QueryCancellationView::governed(self.cancellation.clone(), self.timeout_ms),
        }
    }

    /// Seal only this original registered SQL action's visibility boundary.
    /// A plain view has no statement visibility loan.
    pub fn seal_success_visibility(&mut self) -> GovernedStatementVisibilitySealOutcome {
        match self.visibility.as_mut() {
            Some(visibility) => visibility.seal_success_visibility(),
            None => GovernedStatementVisibilitySealOutcome::Stale,
        }
    }

    pub fn record_client_query_event(
        &self,
        event: ClientQueryEvent,
        time: ClientQueryTime,
    ) -> bool {
        self.visibility.as_ref().is_some_and(|visibility| {
            visibility
                .service
                .port()
                .client_query_lifecycle()
                .is_some_and(|lifecycle| {
                    lifecycle.record_client_query_event(visibility.token, event, time)
                })
        })
    }

    pub fn client_query_timing(&self) -> Option<ClientQueryTiming> {
        self.visibility
            .as_ref()
            .map(|visibility| ClientQueryTiming {
                port: Arc::downgrade(&visibility.service.port()),
                statement: visibility.token,
            })
    }

    /// Freeze the effective user and groups of this exact statement.
    pub fn statement_connector_identity(
        &self,
    ) -> Option<novarocks_connector_types::ConnectorIdentity> {
        let visibility = self.visibility.as_ref()?;
        visibility
            .service
            .port()
            .client_query_lifecycle()?
            .statement_connector_identity(visibility.token)
    }

    /// Borrow observation from the original action and its exact statement.
    pub fn statement_execution_writer(
        &self,
    ) -> Option<crate::query_control::StatementExecutionWriter> {
        let visibility = self.visibility.as_ref()?;
        visibility
            .service
            .port()
            .client_query_lifecycle()?
            .statement_execution_writer(visibility.token)
    }

    /// Fix the original statement clock after the required CPU turn has
    /// exited, then queue the same Root. The Action retains this future.
    pub fn queue_after_session_preparation(
        &mut self,
        timeout: Option<Duration>,
        priority: QueryPriority,
    ) -> Result<SessionQueryAdmission, SessionQueryAdmissionError> {
        let slots = self
            .session_query_admission
            .as_deref_mut()
            .and_then(Option::as_mut)
            .ok_or(SessionQueryAdmissionError::Queue(StatementError::Conflict))?;
        if slots.group.is_none() {
            return Err(SessionQueryAdmissionError::Queue(StatementError::Conflict));
        }
        let decision = self
            .decision
            .ok_or(SessionQueryAdmissionError::Queue(StatementError::Conflict))?;
        self.scope
            .bind_timeout(timeout)
            .map_err(|e| SessionQueryAdmissionError::BindDeadline(e.into()))?;
        let group = slots.group.take().expect("checked pending selection");
        let result = queue_original_query(
            self.scope,
            Some(slots.class),
            StatementScheduling { group, priority },
            decision.admission_usage(),
        );
        result.map_err(SessionQueryAdmissionError::Queue)
    }

    /// Accept ownership only from this Action's original Root admission.
    /// Validation leaves the original grant slot untouched on refusal.
    pub fn accept_session_query_grant_in(
        &mut self,
        grant: &mut Option<QueuedQueryGrant>,
    ) -> Result<(), StatementError> {
        self.scope.check()?;
        let slots = self
            .session_query_admission
            .as_deref_mut()
            .ok_or(StatementError::Conflict)?;
        let pending = slots
            .as_ref()
            .filter(|pending| pending.group.is_none())
            .ok_or(StatementError::Conflict)?;
        let result = self
            .query_result
            .as_deref_mut()
            .ok_or(StatementError::Conflict)?;
        let place = self
            .decision
            .map(|decision| &decision.place)
            .ok_or(StatementError::Conflict)?;
        let grant_ref = grant.as_ref().ok_or(StatementError::Conflict)?;
        if !Arc::ptr_eq(place, &grant_ref.place)
            || !Arc::ptr_eq(place, self.scope.place())
            || !matches!(result, Some(StatementResultCapacity::RootRetention(_)))
        {
            return Err(StatementError::Conflict);
        }
        match (pending.class, grant_ref.window.as_ref()) {
            (ResultWindowClass::Internal, None) => {}
            (class, Some(window))
                if class == window.class() && window.belongs_to(self.scope.results()) => {}
            _ => return Err(StatementError::Conflict),
        }
        let grant = grant.take().expect("matched the original queue grant");
        let retired = grant
            .window
            .and_then(|window| result.replace(StatementResultCapacity::Window(window)));
        *slots = None;
        drop(retired);
        self.record_client_query_event(ClientQueryEvent::Admitted, ClientQueryTime::now());
        Ok(())
    }

    pub fn scope(&self) -> &StatementContext {
        self.scope
    }

    pub fn cancellation(&self) -> &CancellationView {
        self.cancellation
    }

    pub fn timeout_ms(&self) -> Option<u64> {
        governed_timeout_ms(self.cancellation, self.timeout_ms)
    }

    /// Retain only the same original window when the actual result needs it.
    /// A missing alias remains missing; this view cannot acquire a new window.
    pub fn result_window_alias(&self) -> Option<ResultWindowAlias> {
        match &self.query_result {
            Some(slot) => slot.as_ref().map(StatementResultCapacity::retain_alias),
            None => self.result_window.cloned(),
        }
    }

    pub fn execution_owner_slot(&mut self) -> &mut Option<StatementContext> {
        self.execution_owner
    }
}

enum StatementResultCapacity {
    Window(ResultWindowGrant),
    RootRetention(ResultWindowAlias),
}
impl StatementResultCapacity {
    fn retain_alias(&self) -> ResultWindowAlias {
        match self {
            Self::Window(window) => window.retain_alias(),
            Self::RootRetention(retention) => retention.clone(),
        }
    }
}

pub struct GovernedQueryStatementOwner {
    memory_limits: Option<crate::sql::session::ClusterMemoryLimits>,
    service: GovernedControlLink,
    registration: GovernedStatementRegistration,
    scope: StatementContext,
    execution_owner: Option<StatementContext>,
    /// The original result policy. Root data retention carries the configured
    /// byte budget without occupying the later computation's position.
    result_window: Option<StatementResultCapacity>,
    session_query_admission: Option<SessionQueryAdmissionSlots>,
    accepted_delivery_cut: Option<ResultClosingCut>,
    success_visibility_sealed: bool,
    finished: bool,
}

impl GovernedQueryStatementOwner {
    pub fn freeze_memory_limits(&mut self, limits: crate::sql::session::ClusterMemoryLimits) {
        assert!(
            self.memory_limits.replace(limits).is_none(),
            "statement limits already frozen"
        );
    }

    pub fn decision(&self) -> &Arc<crate::cancellation::StatementDecision> {
        &self.registration.decision
    }

    pub fn query_cancellation(&self) -> QueryCancellationView {
        QueryCancellationView::for_statement(
            self.decision().clone(),
            self.registration.decision.fixed_timeout_ms,
        )
    }

    /// Borrow protocol-owned facts for one synchronous action poll. The
    /// caller's original window alias remains outside this non-owning view.
    pub fn action_context<'a>(
        &'a mut self,
        result_window: Option<&'a ResultWindowAlias>,
    ) -> GovernedActionContext<'a> {
        let mut context = GovernedActionContext::new(
            &self.scope,
            &mut self.execution_owner,
            self.registration.cancellation(),
            self.registration.decision.fixed_timeout_ms,
            result_window,
        );
        context.decision = Some(&self.registration.decision);
        context.memory_statement = Some((&self.service, self.registration.token()));
        context.memory_limits = Some(&mut self.memory_limits);
        context
    }

    // Only the SQL ActionBody in its original poll loan supplies this Source.
    fn registered_action_context<'a>(
        &'a mut self,
        result_window: Option<&'a ResultWindowAlias>,
        source: &'a Arc<StatementActionSource>,
    ) -> GovernedActionContext<'a> {
        GovernedActionContext {
            memory_statement: Some((&self.service, self.registration.token())),
            memory_limits: Some(&mut self.memory_limits),
            scope: &self.scope,
            execution_owner: &mut self.execution_owner,
            cancellation: self.registration.cancellation(),
            timeout_ms: self.registration.decision.fixed_timeout_ms,
            result_window,
            decision: Some(&self.registration.decision),
            query_result: Some(&mut self.result_window),
            session_query_admission: Some(&mut self.session_query_admission),
            visibility: Some(StatementVisibilityLoan {
                service: &self.service,
                token: self.registration.token(),
                source: Some(source),
                finished: &self.finished,
                accepted_delivery_cut: &self.accepted_delivery_cut,
                cancellation: self.registration.cancellation(),
                success_visibility_sealed: &mut self.success_visibility_sealed,
            }),
        }
    }

    fn park_control_link(&mut self) {
        let port = self.service.port();
        self.service = GovernedControlLink::Stable(Arc::downgrade(&port));
    }
    fn restore_control_link(&mut self, service: &QueryControlService) {
        let original = self.service.port();
        assert!(
            Arc::ptr_eq(&original, &service.port),
            "same statement control authority"
        );
        self.service = GovernedControlLink::Strong(service.clone());
    }

    pub fn token(&self) -> StatementToken {
        self.registration.token()
    }

    /// Observe query analysis.
    pub fn client_query_timing(&self) -> ClientQueryTiming {
        ClientQueryTiming {
            port: Arc::downgrade(&self.service.port()),
            statement: self.token(),
        }
    }

    /// The report of the stage that does the work of a command without Tasks.
    pub fn command_start(&self) -> CommandStart {
        CommandStart::new(self.decision())
    }

    /// A command without Tasks runs from here, once it is admitted.
    pub fn observe_execution(&self) {
        let decision = self.decision();
        if decision.place.is_granted() && self.scope.check().is_ok() {
            decision.begin_execution();
        }
    }

    pub fn scope(&self) -> &StatementContext {
        &self.scope
    }

    pub fn cancellation(&self) -> &CancellationView {
        self.registration.cancellation()
    }

    pub fn timeout_ms(&self) -> Option<u64> {
        governed_timeout_ms(
            self.cancellation(),
            self.registration.decision.fixed_timeout_ms,
        )
    }

    /// Retain the statement's original result author. Internal retention alone
    /// cannot create computation, manifest, or action authority.
    pub fn result_window_alias(&self) -> Option<ResultWindowAlias> {
        self.result_window
            .as_ref()
            .map(StatementResultCapacity::retain_alias)
    }

    pub(crate) fn execution_owner_matches_scope(&self) -> bool {
        // Both fields are minted together by the same statement constructor.
        // The StatementContext is move-only; this read grants no capacity or locator.
        self.execution_owner
            .as_ref()
            .is_some_and(|owner| owner.same_statement(&self.scope))
    }

    /// Borrow the original stable slot for a synchronous, in-place QA start.
    /// A refusal must leave this slot intact; a successful start installs the
    /// same owner in QA before returning any notification tail.
    pub fn execution_owner_slot(&mut self) -> &mut Option<StatementContext> {
        &mut self.execution_owner
    }

    /// Move the original statement into the execution slot. This transfer
    /// does not release the admission position.
    pub fn take_execution_owner(&mut self) -> Option<StatementContext> {
        self.execution_owner.take()
    }

    /// Return the statement context after synchronous execution so that
    /// result delivery can keep using the original windows.
    pub fn restore_execution_owner(&mut self, owner: StatementContext) {
        assert!(
            self.execution_owner.is_none(),
            "governed statement must not retain two execution owners"
        );
        self.execution_owner = Some(owner);
    }

    /// Drop the execution reference. Protocol settlement returns the permit.
    pub fn complete_execution(&mut self) {
        self.execution_owner.take();
    }

    fn release_terminal_concurrency(&mut self) {
        // HTTP binds the same position before enqueue and settles it only
        // after delivery. A direct session has no second protocol owner.
        if !self.registration.client_settles {
            self.registration.decision.freeze_silent();
            self.registration.decision.publish_settlement();
        }
    }

    /// Accept a cancellation delivery cut after publication/fetch dispatch has
    /// stopped. Only the computation permit is returned here. The statement
    /// generation, business responsibility and external effects stay owned
    /// through the protocol's independent closing/actual exit boundary.
    pub fn accept_cancel_delivery_cut(&mut self) -> Result<bool, StatementError> {
        if self.finished || self.success_visibility_sealed || self.cancellation().reason().is_none()
        {
            return Err(StatementError::Conflict);
        }
        if self.accepted_delivery_cut.is_some() {
            return Ok(false);
        }
        self.accepted_delivery_cut = Some(ResultClosingCut::AcceptedCancellation);
        Ok(self.registration.decision.settle_admission())
    }

    /// The originating failure owner uses this only after its failure cut has
    /// stopped new delivery work. It does not invent client cancellation or
    /// settle business/external effects, even after success visibility sealed.
    pub fn accept_failed_delivery_cut(&mut self) -> Result<bool, StatementError> {
        if self.finished {
            return Err(StatementError::Released);
        }
        if self.accepted_delivery_cut.is_some() {
            return Ok(false);
        }
        self.accepted_delivery_cut = Some(ResultClosingCut::OriginatingFailure);
        Ok(self.registration.decision.settle_admission())
    }
    pub fn seal_success_visibility(&mut self) -> GovernedStatementVisibilitySealOutcome {
        StatementVisibilityLoan {
            service: &self.service,
            token: self.registration.token(),
            source: None,
            finished: &self.finished,
            accepted_delivery_cut: &self.accepted_delivery_cut,
            cancellation: self.registration.cancellation(),
            success_visibility_sealed: &mut self.success_visibility_sealed,
        }
        .seal_success_visibility()
    }

    pub fn finish(mut self) -> GovernedStatementFinishOutcome {
        self.finish_inner()
    }

    /// Finish a cancelled read before its root owner has been handed to the
    /// logical-execution supervisor. At this point no attempt, output, or
    /// external-effect owner exists, so the known cancellation control reaches
    /// its terminal boundary with the local read start failure.
    pub fn finish_unstarted_read_after_cancellation(mut self) -> GovernedStatementFinishOutcome {
        self.finish_inner()
    }

    pub fn fail(mut self, reason: CancellationReason) -> GovernedStatementFinishOutcome {
        if self.success_visibility_sealed {
            return self.protocol_fail_inner();
        } else {
            let _ = self
                .service
                .port()
                .cancel_governed_statement(self.registration.token(), reason);
        }
        self.finish_inner()
    }

    /// Settle a protocol or encoding failure without inventing a client
    /// cancellation reason. This remains valid after success visibility was
    /// sealed: the statement is no longer cancellable, but EOF failure still
    /// cannot become a successful result.
    pub fn protocol_fail(mut self) -> GovernedStatementFinishOutcome {
        self.protocol_fail_inner()
    }

    /// Only the same stable Source uses this after its actual action/result
    /// exit. Keep the original registry entry until every callback here returns.
    fn cleanup_abandoned_action_in_place(&mut self) {
        assert!(!self.finished, "one original statement cleanup attempt");
        self.finished = true;
        self.release_terminal_concurrency();
        // Other aliases retain their data until their own actual exit.
        self.result_window.take();
    }

    fn protocol_fail_inner(&mut self) -> GovernedStatementFinishOutcome {
        if self.finished {
            return GovernedStatementFinishOutcome::Stale;
        }
        self.finished = true;
        self.release_terminal_concurrency();

        self.service
            .port()
            .fail_governed_statement(self.registration.token())
    }

    fn finish_inner(&mut self) -> GovernedStatementFinishOutcome {
        if self.accepted_delivery_cut == Some(ResultClosingCut::OriginatingFailure) {
            return self.protocol_fail_inner();
        }
        if self.finished {
            return GovernedStatementFinishOutcome::Stale;
        }
        self.finished = true;
        self.release_terminal_concurrency();

        self.service
            .port()
            .finish_governed_statement(self.registration.token())
    }
}

impl Drop for GovernedQueryStatementOwner {
    fn drop(&mut self) {
        if !self.finished {
            if self
                .registration
                .decision
                .defer_until_command_exit(self.registration.client_settles)
            {
                return;
            }
            if self.success_visibility_sealed {
                self.finished = true;
                self.release_terminal_concurrency();
                let _ = self
                    .service
                    .port()
                    .fail_governed_statement(self.registration.token());
            } else {
                let _ = self.service.port().cancel_governed_statement(
                    self.registration.token(),
                    CancellationReason::StatementAbandoned,
                );
                let _ = self.finish_inner();
            }
        }
    }
}

#[cfg(test)]
#[allow(
    dead_code,
    reason = "Retained for staged query-execution contract and lifecycle integration."
)]
struct TestQueryControlPort;

#[cfg(test)]
impl QueryControlPort for TestQueryControlPort {
    fn cut_statement(
        &self,
        _decision: &Arc<crate::cancellation::StatementDecision>,
        _target: StatementCutTarget<'_>,
    ) -> Option<StatementCutReceipt> {
        None
    }

    fn termination_timeout(&self) -> std::time::Duration {
        novarocks_execution_types::DEFAULT_TASK_TERMINATION_TIMEOUT
    }

    fn mint_client_query_id(&self) -> ClientQueryId {
        panic!("test control does not mint client queries")
    }
    fn register_session(
        &self,
        _identity: SessionIdentity,
    ) -> Result<SessionToken, QueryControlError> {
        Err(QueryControlError::UnknownSession)
    }

    fn unregister_session(&self, _token: SessionToken) {}

    fn begin_statement(
        &self,
        _session: SessionToken,
    ) -> Result<StatementRegistration, QueryControlError> {
        Err(QueryControlError::UnknownSession)
    }

    fn finish_statement(&self, _statement: StatementToken) -> StatementFinishOutcome {
        StatementFinishOutcome::Stale
    }

    fn begin_statement_with_governed_cancellation(
        &self,
        _session: SessionToken,
        _cancellation: GovernedStatementCancellation,
        _timeout_ms: Option<u64>,
        _statement_text: Option<Arc<str>>,
    ) -> Result<GovernedStatementRegistration, QueryControlError> {
        Err(QueryControlError::UnknownSession)
    }

    fn finish_governed_statement(
        &self,
        _statement: StatementToken,
    ) -> GovernedStatementFinishOutcome {
        GovernedStatementFinishOutcome::Stale
    }

    fn seal_governed_statement_visibility(
        &self,
        _statement: StatementToken,
    ) -> GovernedStatementVisibilitySealOutcome {
        GovernedStatementVisibilitySealOutcome::Stale
    }

    fn seal_governed_statement_action_visibility(
        &self,
        _request: &StatementActionVisibilityRequest<'_>,
    ) -> GovernedStatementVisibilitySealOutcome {
        // This fixture does not publish or supervise SQL Actions.
        GovernedStatementVisibilitySealOutcome::Stale
    }

    fn fail_governed_statement(
        &self,
        _statement: StatementToken,
    ) -> GovernedStatementFinishOutcome {
        GovernedStatementFinishOutcome::Stale
    }

    fn cancel_governed_statement_guarded(
        &self,
        _statement: StatementToken,
        _reason: CancellationReason,
        _guard: Option<StatementRequestGuard<'_>>,
    ) -> Result<Option<CancellationReceipt>, StatementError> {
        Ok(None)
    }

    fn cancel_session_statement(
        &self,
        _session: SessionToken,
        _reason: QueryCancellationReason,
    ) -> QueryCancelOutcome {
        QueryCancelOutcome::UnknownSession
    }

    fn cancel_all(&self, _reason: QueryCancellationReason) {}
}

pub use novarocks_coordination::memory::{StatementMemoryControl, StatementRequestGuard};

#[derive(Clone)]
enum MemoryRoot {
    Statement(std::sync::Weak<dyn QueryControlPort>, StatementToken),
    Independent(crate::cancellation::deadlines::StatementContext),
}

impl novarocks_coordination::memory::MemoryRootPort for MemoryRoot {
    #[cfg(novarocks_dev_controls)]
    fn statement_token(&self) -> Option<(u64, u64)> {
        match self {
            Self::Statement(_, token) => Some((token.session().key().get(), token.generation())),
            Self::Independent(_) => None,
        }
    }
    fn request(
        &self,
        reason: novarocks_failure_types::ClusterMemoryFailure,
        guard: StatementRequestGuard<'_>,
    ) -> Result<Option<CancellationReceipt>, StatementError> {
        let reason = CancellationReason::ClusterMemory(reason);
        match self {
            MemoryRoot::Statement(control, token) => match control.upgrade() {
                Some(control) => {
                    control.cancel_governed_statement_guarded(*token, reason, Some(guard))
                }
                None => Ok(None),
            },
            MemoryRoot::Independent(requester) => {
                let receipt = requester.record_cancel(reason);
                drop(guard);
                requester.propagate();
                Ok(Some(receipt))
            }
        }
    }
}
