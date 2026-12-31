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

//! One decision per registered statement. The original cancellation cell
//! arbitrates success, cancellation and the first final domain failure. The
//! statement lock adds the typed error and serializes effects with delivery.

use super::progress::StatementProgress;
use crate::api::{PublicationFacts, StatementExternalEffectDisposition as Effect};
use crate::cancellation::deadlines::{CancellationReceipt, CancellationView, StatementContext};
use crate::optimizer_rules::{OptimizerRuleSummary, OptimizerRuleTotals, StatementRuleSummaries};
use crate::query_control::ClientQueryTime;
use crate::session_control::{GovernedStatementCancellation, StatementToken};
use crate::session_error::QueryServiceError;
use crate::statement_usage::{StatementUsageReader, StatementUsageWriter};
use novarocks_query_admission::{CancellationReason, PlanningTimeLimit, StatementPlace};
use novarocks_sql::compiler::SqlRuleStatisticsObserver;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::Instant;

type ExecutionSet = Arc<Mutex<std::collections::BTreeSet<novarocks_execution_types::QueryId>>>;

struct AdmissionUsageReader {
    cumulative: StatementUsageReader,
    executions: ExecutionSet,
}

impl novarocks_query_admission::UsageSource for AdmissionUsageReader {
    fn read_usage(&self) -> novarocks_query_admission::Usage {
        self.cumulative.read_usage()
    }

    fn memory_bytes(&self, lookup: &dyn Fn(i64, i64) -> u128) -> u128 {
        self.executions
            .lock()
            .unwrap()
            .iter()
            .map(|id| lookup(id.high(), id.low()))
            .sum()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StatementFailure {
    Cancellation(CancellationReason),
    Error(Arc<QueryServiceError>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FirstFailure {
    pub at: Instant,
    pub cause: StatementFailure,
}

#[derive(Default)]
struct Operation {
    confirmed: PublicationFacts,
    pending: bool,
}

#[derive(Clone, Copy)]
struct EffectSnapshot {
    facts: PublicationFacts,
    writes: Option<crate::statement_usage::StatementWriteEffects>,
}

#[derive(Default)]
struct State {
    query_credentials: crate::session::StatementCredentials,
    failure: Option<FirstFailure>,
    earlier_cut: Option<Instant>,
    next: u64,
    current: BTreeMap<u64, Operation>,
    completed: PublicationFacts,
    frozen: Option<EffectSnapshot>,
    settled_at: Option<Instant>,
    jobs: Vec<Arc<crate::cpu::bounded_worker::BoundedWorkerActualExit>>,
    cleanup_kind: Option<crate::reclaim::QueryWorkKind>,
    join_pending: bool,
    command_returned: bool,
    abandoned: Option<bool>,
}

impl State {
    fn facts(&self) -> PublicationFacts {
        let mut total = self.completed;
        for op in self.current.values() {
            let mut facts = op.confirmed;
            if op.pending {
                facts.disposition = Some(Effect::CommitUnknown);
            }
            total.include(facts);
        }
        total
    }

    fn first(&self, view: &CancellationView) -> Option<FirstFailure> {
        if self.frozen.is_some() {
            return self.failure.clone();
        }
        self.failure.clone().or_else(|| {
            view.decision().map(|(reason, at)| FirstFailure {
                at,
                cause: StatementFailure::Cancellation(reason),
            })
        })
    }
}

#[derive(Debug)]
pub struct StatementCut {
    pub first: FirstFailure,
    pub facts: PublicationFacts,
}

// Design: ADR-0340 (docs/adr/ADR-0340-query-failure-isolation-and-bounded-waits.md)
/// This capability is bound once at registration. It cannot be rebound to
/// another generation through a session lookup or a replaced stop token.
pub struct StatementDecision {
    query_id: Arc<str>,
    token: StatementToken,
    view: CancellationView,
    // Ordinary statements know this at registration. WITH SESSION binds
    // its duration on the same cancellation view after preparation.
    pub(crate) fixed_timeout_ms: Option<u64>,
    pub(super) requester: StatementContext,
    // The effective connector origin and overrides outlive planning. Each
    // attempt binds them to its own deadline, I/O admission and lease sink.
    connector_session: OnceLock<Arc<crate::sql::session::registry::SessionPropertyInputs>>,
    /// Fixed with the effective session of this statement.
    pub(super) planning_limit: OnceLock<PlanningTimeLimit>,
    timeout: Duration,
    pub(crate) place: Arc<StatementPlace>,
    executions: ExecutionSet,
    usage: StatementUsageWriter,
    description: OnceLock<PublicDescription>,
    early_writes: OnceLock<()>,
    pub(crate) progress: StatementProgress,
    #[cfg(any(test, novarocks_dev_controls))]
    on_return: OnceLock<Box<dyn Fn(crate::statement_usage::StatementUsage) + Send + Sync>>,
    #[cfg(test)]
    pub(crate) settlement_results: Mutex<Vec<bool>>,
    state: Mutex<State>,
    changed: Notify,
    rules: StatementRuleSummaries,
    rule_totals: Arc<OptimizerRuleTotals>,
}

/// Where the original client statement is described. History owns the facts.
struct PublicDescription {
    facts: std::sync::Weak<crate::query_control::ClientQueryFacts>,
    user: Arc<str>,
}

pub struct CommandReturn(Arc<StatementDecision>);
impl Drop for CommandReturn {
    fn drop(&mut self) {
        self.0.state.lock().unwrap().command_returned = true;
    }
}

impl StatementDecision {
    pub(crate) fn new(
        query_id: Arc<str>,
        token: StatementToken,
        cancellation: &GovernedStatementCancellation,
        fixed_timeout_ms: Option<u64>,
        timeout: Duration,
        rule_totals: Arc<OptimizerRuleTotals>,
    ) -> Arc<Self> {
        Arc::new(Self {
            query_id,
            token,
            view: cancellation.view().clone(),
            fixed_timeout_ms,
            requester: cancellation.requester().clone(),
            connector_session: OnceLock::new(),
            planning_limit: OnceLock::new(),
            timeout,
            place: cancellation.requester().place().clone(),
            executions: ExecutionSet::default(),
            usage: StatementUsageWriter::new(),
            description: OnceLock::new(),
            early_writes: OnceLock::new(),
            progress: StatementProgress::default(),
            #[cfg(any(test, novarocks_dev_controls))]
            on_return: OnceLock::new(),
            #[cfg(test)]
            settlement_results: Mutex::default(),
            state: Mutex::default(),
            changed: Notify::new(),
            rules: StatementRuleSummaries::default(),
            rule_totals,
        })
    }

    pub(crate) fn bind_query_credentials(&self, credentials: crate::session::StatementCredentials) {
        let mut state = self.state.lock().unwrap();
        if state.frozen.is_none() {
            state.query_credentials = credentials;
        }
    }

    pub(crate) fn query_credentials(
        &self,
    ) -> Result<crate::session::StatementCredentials, &'static str> {
        let state = self.state.lock().unwrap();
        if state.frozen.is_some() {
            return Err("Statement has already settled");
        }
        Ok(state.query_credentials.clone())
    }

    pub(crate) fn describe_in(
        &self,
        facts: &Arc<crate::query_control::ClientQueryFacts>,
        user: &Arc<str>,
    ) {
        let _ = self.description.set(PublicDescription {
            facts: Arc::downgrade(facts),
            user: Arc::clone(user),
        });
    }

    pub(super) fn publish_references(
        &self,
        references: novarocks_sql::compiler::StatementReferences,
    ) {
        if let Some(description) = self.description.get()
            && let Some(facts) = description.facts.upgrade()
        {
            facts.record_references(references.for_user(&description.user));
        }
    }

    pub(super) fn planning_usage(&self) -> Option<&StatementUsageWriter> {
        self.progress.is_planning().then_some(&self.usage)
    }

    pub fn usage_writer(&self) -> StatementUsageWriter {
        self.usage.clone()
    }

    pub(crate) fn admission_usage(&self) -> impl novarocks_query_admission::UsageSource + use<> {
        AdmissionUsageReader {
            cumulative: self.usage_reader(),
            executions: Arc::clone(&self.executions),
        }
    }

    pub fn usage_reader(&self) -> StatementUsageReader {
        self.usage.reader()
    }

    pub(crate) fn settle_usage(&self) -> crate::statement_usage::StatementSample {
        self.usage.settle()
    }

    /// This statement does its work without Tasks from here on.
    pub fn begin_execution(&self) {
        self.progress.begin_execution(ClientQueryTime::now());
    }

    /// Planning reports here what each optimizer rule and step cost.
    pub fn rule_statistics_observer(self: &Arc<Self>) -> Arc<SqlRuleStatisticsObserver> {
        let statement = Arc::clone(self);
        Arc::new(move |statistics| {
            statement.rules.merge(statistics);
            statement.rule_totals.merge(statistics);
        })
    }

    pub(crate) fn rule_summaries(&self) -> Vec<OptimizerRuleSummary> {
        self.rules.snapshot()
    }

    /// The registry reports a committed execution outside its lock. A late
    /// installation cannot attach to a returned statement position.
    pub(crate) fn associate_execution(&self, query: novarocks_execution_types::QueryId) {
        let mut executions = self.executions.lock().unwrap();
        if self.place.is_granted() {
            executions.insert(query);
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn associated_executions(
        &self,
    ) -> std::collections::BTreeSet<novarocks_execution_types::QueryId> {
        self.executions.lock().unwrap().clone()
    }

    pub fn query_id(&self) -> &Arc<str> {
        &self.query_id
    }

    pub fn token(&self) -> StatementToken {
        self.token
    }

    pub(crate) fn freeze_connector_session(
        &self,
        inputs: &crate::sql::session::registry::SessionPropertyInputs,
        zone: &str,
    ) {
        let mut session = inputs.clone();
        if let Some(origin) = &session.origin {
            session.origin = Some(Arc::new(origin.as_ref().clone().with_time_zone(zone)));
            assert!(
                self.connector_session.set(Arc::new(session)).is_ok(),
                "connector session already frozen"
            );
        }
    }

    pub(crate) fn connector_session(
        &self,
    ) -> Option<Arc<crate::sql::session::registry::SessionPropertyInputs>> {
        self.connector_session.get().cloned()
    }

    /// Fix the limit of every later planning segment of this statement.
    pub fn freeze_planning_limit(&self, limit: PlanningTimeLimit) {
        assert!(
            self.planning_limit.set(limit).is_ok(),
            "statement limits already frozen"
        );
    }

    pub fn cancellation(&self) -> &CancellationView {
        &self.view
    }

    /// Only final failures belong here. A connector still resolving an
    /// ambiguous result or a retryable intermediate step must not call this.
    pub fn fail(&self, error: QueryServiceError) -> bool {
        self.record(error, false, |_| {})
    }

    /// A real delivery error is possible after the session effect was sealed.
    pub fn protocol_fail(&self, error: QueryServiceError) -> bool {
        self.record(error, true, |_| {})
    }

    /// The adapter holds its delivery lock until it has associated the wire
    /// error with the winner. Release that lock in `publish`, before any wake.
    pub fn protocol_fail_with(&self, error: QueryServiceError, publish: impl FnOnce(bool)) -> bool {
        self.record(error, true, publish)
    }

    fn record(&self, error: QueryServiceError, delivery: bool, publish: impl FnOnce(bool)) -> bool {
        let cause = StatementFailure::Error(Arc::new(error));
        let mut state = self.state.lock().unwrap();
        if state.frozen.is_some() || state.failure.is_some() {
            drop(state);
            publish(false);
            return false;
        }
        let outcome = self.requester.record_cancel(CancellationReason::Requested);
        let won = match outcome {
            CancellationReceipt::Requested => true,
            CancellationReceipt::SuccessSealed => delivery,
            CancellationReceipt::AlreadyRequested(_) | CancellationReceipt::Rejected(_) => false,
        };
        if won {
            let at = self.view.decision().map_or_else(Instant::now, |(_, at)| at);
            state.failure = Some(FirstFailure { at, cause });
        }
        drop(state);
        publish(won);
        self.requester.propagate();
        if won {
            self.changed.notify_waiters();
        }
        won
    }

    /// Select the original primary failure without losing facts that only
    /// became known while the connector was closing.
    pub fn select_error(&self, observed: QueryServiceError) -> QueryServiceError {
        let mut selected = match self.first().map(|first| first.cause) {
            Some(StatementFailure::Error(error)) => (*error).clone(),
            Some(StatementFailure::Cancellation(CancellationReason::DeadlineExceeded)) => {
                match super::governed_timeout_ms(&self.view, self.fixed_timeout_ms) {
                    Some(timeout_ms) => crate::session_outcome::cancellation_error(
                        super::QueryCancellationReason::DeadlineExceeded { timeout_ms },
                    ),
                    None => crate::session_outcome::governed_cancellation_error(
                        CancellationReason::DeadlineExceeded,
                    ),
                }
            }
            Some(StatementFailure::Cancellation(reason)) => {
                crate::session_outcome::governed_cancellation_error(reason)
            }
            None => observed.clone(),
        };
        if selected.compile_control_error().is_none() && observed.compile_control_error().is_some()
        {
            selected = selected.with_compile_control(observed.compile_control_error());
        }
        if let Some(terminal) = observed.publication_terminal() {
            selected = selected.attach_publication_terminal(terminal.clone());
        }
        if let Some(disposition) = observed.external_effect_disposition() {
            selected = selected.attach_external_effect_disposition(disposition);
        }
        let snapshot = self.snapshot(&self.state.lock().unwrap());
        let selected = selected.with_statement_facts(snapshot.facts);
        if let Some(effects) = snapshot.writes {
            selected.with_early_writes(effects)
        } else {
            selected
        }
    }

    pub fn terminal_error(&self) -> QueryServiceError {
        self.select_error(QueryServiceError::new(
            crate::session_error::QueryServiceErrorKind::Internal,
            "statement returned after terminal delivery",
        ))
    }

    /// Attribute the current wait to the actual call, independently of SQL kind.
    pub fn waiting_for_publication(&self, abort: bool) {
        let mut state = self.state.lock().unwrap();
        if state.frozen.is_none() {
            state.cleanup_kind = Some(if abort {
                crate::reclaim::QueryWorkKind::ArtifactCleanup
            } else {
                crate::reclaim::QueryWorkKind::Publication
            });
        }
    }
    /// The original wait category is frozen with the statement at cutoff.
    pub fn cleanup_kind(&self) -> crate::reclaim::QueryWorkKind {
        self.state
            .lock()
            .unwrap()
            .cleanup_kind
            .unwrap_or(crate::reclaim::QueryWorkKind::Statement)
    }

    pub(crate) fn command_pending(&self) -> bool {
        self.state.lock().unwrap().join_pending
    }

    pub fn command_receiver_dropped(&self) {
        let _ = self
            .requester
            .cancel(CancellationReason::StatementAbandoned);
    }

    /// Only the original task publishes its return. Arrival at a deadline
    /// and return use the same lock, independently of when the join wakes.
    pub fn start_command(self: &Arc<Self>) -> CommandReturn {
        self.state.lock().unwrap().join_pending = true;
        CommandReturn(self.clone())
    }

    // A command can unwind before its join reports the typed panic. The
    // observer of that same join finishes the original registration.
    pub fn defer_until_command_exit(&self, client_settles: bool) -> bool {
        let mut state = self.state.lock().unwrap();
        if !state.join_pending {
            return false;
        }
        state.abandoned = Some(client_settles);
        true
    }

    pub(crate) fn joined(&self) -> Option<bool> {
        let mut state = self.state.lock().unwrap();
        state.join_pending = false;
        state.abandoned.take()
    }

    pub fn observe_command_job<T>(&self, receipt: &crate::cpu::ExecutorJobReceipt<T>) {
        self.state.lock().unwrap().jobs.push(receipt.exit.clone());
    }

    /// Called only by the observer of the original command join. The
    /// command cannot submit another CPU job after the join has returned.
    pub fn take_command_exits(&self) -> Vec<crate::reclaim::RemainingQueryWork> {
        let jobs = std::mem::take(&mut self.state.lock().unwrap().jobs);
        jobs.into_iter()
            .map(|job| -> crate::reclaim::RemainingQueryWork {
                Box::pin(async move {
                    match std::future::poll_fn(|cx| job.poll(cx)).await {
                        Ok(()) => Ok("exited"),
                        Err(_) => Err(Box::new(job) as Box<dyn Send>),
                    }
                })
            })
            .collect()
    }

    // Called under the original source lock. Timer readiness alone cannot
    // take a later local phase or detach an exclusively remote wait.
    pub(crate) fn cleanup_due_now(&self, local: Option<Instant>) -> Option<Instant> {
        let state = self.state.lock().unwrap();
        let now = Instant::now();
        if let Some(first) = state.first(&self.view) {
            return (now >= self.cut(&state, &first)).then_some(first.at);
        }
        let start = state.settled_at?.max(local?);
        (now >= start + self.timeout).then_some(start)
    }

    pub async fn cleanup_due(&self, local: Instant) -> Instant {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let settled = {
                let state = self.state.lock().unwrap();
                state
                    .settled_at
                    .filter(|_| state.first(&self.view).is_none())
            };
            if let Some(at) = settled {
                let start = at.max(local);
                tokio::select! {
                    first = self.due() => return first.at,
                    _ = tokio::time::sleep_until(start + self.timeout) => {
                        if let Some(at) = self.cleanup_due_now(Some(local)) {
                            return at;
                        }
                    }
                    _ = changed => continue,
                }
                continue;
            }
            tokio::select! {
                first = self.due() => return first.at,
                _ = changed => (),
            }
        }
    }

    pub fn first(&self) -> Option<FirstFailure> {
        self.state.lock().unwrap().first(&self.view)
    }

    /// Read the original limit without starting or extending a timer.
    pub fn cleanup_deadline(&self) -> Option<Instant> {
        let state = self.state.lock().unwrap();
        state
            .first(&self.view)
            .map(|first| self.cut(&state, &first))
    }

    pub fn shorten_cleanup(&self, at: Instant) {
        let mut state = self.state.lock().unwrap();
        if state.earlier_cut.is_none_or(|old| at < old) {
            state.earlier_cut = Some(at);
            drop(state);
            self.changed.notify_waiters();
        }
    }

    fn cut(&self, state: &State, first: &FirstFailure) -> Instant {
        let deadline = first.at + self.timeout;
        state.earlier_cut.map_or(deadline, |at| at.min(deadline))
    }

    /// A signal only. Both normal return and the deadline still have to
    /// compete for freeze() on this same registration.
    pub async fn due(&self) -> FirstFailure {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            // Materialize a deadline that expired before subscription. Only
            // the workload owner propagates it, outside the statement lock.
            let _ = self.view.reason();
            let limit = {
                let state = self.state.lock().unwrap();
                state
                    .first(&self.view)
                    .map(|first| (self.cut(&state, &first), first))
            };
            if let Some((at, first)) = limit {
                tokio::select! {
                    _ = tokio::time::sleep_until(at) => return first,
                    _ = changed => (),
                }
            } else {
                tokio::select! {
                    _ = self.view.cancelled() => (),
                    _ = changed => (),
                }
            }
        }
    }

    /// Called under the original registration lock. This never notifies,
    /// releases workload capacity or destroys the original execution.
    pub(crate) fn cut_if_due(&self) -> Option<StatementCut> {
        let mut state = self.state.lock().unwrap();
        if state.frozen.is_some() {
            return None;
        }
        if state.join_pending && state.command_returned {
            return None;
        }
        let first = state.first(&self.view)?;
        if Instant::now() < self.cut(&state, &first) {
            return None;
        }
        let snapshot = self.snapshot(&state);
        let facts = snapshot.facts;
        state.failure = Some(first.clone());
        state.settled_at = Some(Instant::now());
        // Existing operations retain their own finalization context. A result
        // page or a replay of a terminal decision cannot acquire a new one.
        state.query_credentials = Default::default();
        state.frozen = Some(snapshot);
        Some(StatementCut { first, facts })
    }

    #[cfg(any(test, novarocks_dev_controls))]
    pub fn observe_permit_return(
        &self,
        observer: impl Fn(crate::statement_usage::StatementUsage) + Send + Sync + 'static,
    ) {
        // Auxiliary work may select the same original statement again.
        self.on_return.get_or_init(|| Box::new(observer));
    }

    #[cfg(novarocks_dev_controls)]
    pub fn observe_quotas(
        &self,
        observer: impl Fn(&novarocks_query_admission::QuotaEvent) + Send + Sync + 'static,
    ) {
        self.place.observe_quotas(observer);
    }

    pub(crate) fn settle_admission(&self) -> bool {
        #[cfg(any(test, novarocks_dev_controls))]
        let before = self
            .on_return
            .get()
            .map(|observer| (observer, self.usage_reader().read()));
        let returned = self.requester.settle();
        if returned {
            self.executions.lock().unwrap().clear();
        }
        #[cfg(test)]
        self.settlement_results.lock().unwrap().push(returned);
        #[cfg(any(test, novarocks_dev_controls))]
        if returned && let Some((observer, usage)) = before {
            observer(usage);
        }
        returned
    }

    /// Complete the notification tail only after the original registry has
    /// published the conclusion and released its lock.
    pub(crate) fn publish_settlement(&self) {
        self.settle_admission();
        self.changed.notify_waiters();
    }

    pub fn is_frozen(&self) -> bool {
        self.state.lock().unwrap().frozen.is_some()
    }

    pub fn allow_early_writes(&self) {
        self.early_writes.get_or_init(|| ());
    }

    fn early_effects(&self) -> Option<crate::statement_usage::StatementWriteEffects> {
        self.early_writes.get()?;
        let evidence = self.usage.write_effects();
        (evidence != Default::default()).then_some(evidence)
    }
    fn snapshot(&self, state: &State) -> EffectSnapshot {
        if let Some(frozen) = state.frozen {
            return frozen;
        }
        let mut facts = state.facts();
        let writes = self.early_effects();
        if let Some(e) = writes {
            facts.disposition = Effect::combine(
                facts.disposition,
                Some(if e.committed_rows > 0 {
                    Effect::KnownCommitted
                } else {
                    Effect::CommitUnknown
                }),
            );
        }
        EffectSnapshot { facts, writes }
    }

    pub fn facts(&self) -> PublicationFacts {
        self.snapshot(&self.state.lock().unwrap()).facts
    }

    /// The winner closes every subsequent handoff before publishing its
    /// terminal result. Losers may inspect the snapshot for diagnostics.
    pub fn freeze(&self) -> Option<(Option<FirstFailure>, PublicationFacts)> {
        let outcome = self.freeze_silent()?;
        self.changed.notify_waiters();
        Some(outcome)
    }

    pub(crate) fn freeze_silent(&self) -> Option<(Option<FirstFailure>, PublicationFacts)> {
        let mut state = self.state.lock().unwrap();
        if state.frozen.is_some() {
            return None;
        }
        let snapshot = self.snapshot(&state);
        let facts = snapshot.facts;
        let first = state.first(&self.view);
        state.failure = first.clone();
        state.settled_at = Some(Instant::now());
        state.query_credentials = Default::default();
        state.frozen = Some(snapshot);
        Some((first, facts))
    }

    /// Called for an actual mutation intent, never inferred from a statement
    /// class. Before the first handoff the operation is known not to have run.
    pub fn operation(self: &Arc<Self>) -> Option<PublicationOperation> {
        let mut state = self.state.lock().unwrap();
        if state.frozen.is_some() {
            return None;
        }
        let id = state.next.checked_add(1)?;
        state.next = id;
        state.current.insert(
            id,
            Operation {
                confirmed: PublicationFacts {
                    disposition: Some(Effect::KnownUncommitted),
                    confirmed_deletion: false,
                },
                pending: false,
            },
        );
        Some(PublicationOperation {
            statement: Arc::downgrade(self),
            id,
        })
    }
}

/// All batches and final evidence for one business operation share its identity.
#[derive(Clone)]
pub struct PublicationOperation {
    statement: std::sync::Weak<StatementDecision>,
    id: u64,
}

impl PublicationOperation {
    /// Claim a single new step. The caller must immediately invoke the
    /// transport, native mutation or delete batch after a successful claim.
    pub fn authorize(&self) -> bool {
        let Some(statement) = self.statement.upgrade() else {
            return false;
        };
        let mut state = statement.state.lock().unwrap();
        if state.frozen.is_some() || state.failure.is_some() || !statement.view.is_open() {
            return false;
        }
        let Some(op) = state.current.get_mut(&self.id) else {
            return false;
        };
        if op.pending {
            return false;
        }
        op.pending = true;
        true
    }

    /// Evidence for this original operation replaces its provisional result.
    /// Already confirmed deletion is monotonic across batches.
    pub fn observe(&self, facts: PublicationFacts, finished: bool) {
        let Some(statement) = self.statement.upgrade() else {
            return;
        };
        let mut state = statement.state.lock().unwrap();
        if state.frozen.is_some() {
            return;
        }
        let Some(op) = state.current.get_mut(&self.id) else {
            return;
        };
        op.confirmed.confirmed_deletion |= facts.confirmed_deletion;
        op.confirmed.disposition = facts.disposition;
        op.pending = false;
        if finished {
            let confirmed = op.confirmed;
            state.current.remove(&self.id);
            state.completed.include(confirmed);
        }
    }
}

impl novarocks_coordination::delivery::ClientFailure for StatementDecision {
    fn fail(&self, error: novarocks_coordination_types::QueryExecutionError) {
        self.fail(crate::session_outcome::governed_query_execution_error(
            error,
        ));
    }
}
