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

//! Request-scoped, first-wins cancellation capability.

use std::sync::{Arc, OnceLock};

pub use novarocks_statement_context::deadlines;
mod decision;
mod planning;
mod progress;
pub use decision::{
    CommandReturn, FirstFailure, PublicationOperation, StatementCut, StatementDecision,
    StatementFailure,
};
pub use progress::CommandStart;

#[derive(Default)]
struct QueryCancellationState {
    reason: OnceLock<QueryCancellationReason>,
    stop: novarocks_resource_api::stop::StopSource,
}

/// The actor that first requested cancellation for a statement.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QueryCancellationReason {
    ClusterMemory(novarocks_failure_types::ClusterMemoryFailure),
    ExecutionCancellationRequested,
    ExecutionOwnerDropped,
    ExplicitKill {
        requester_session: crate::session_control::ClientSessionKey,
    },
    ExplicitKillConnection {
        requester_session: crate::session_control::ClientSessionKey,
    },
    ClientCancelRequested,
    ClientDisconnected,
    DeadlineExceeded {
        timeout_ms: u64,
    },
    /// One planning segment reached the statement's planning limit.
    PlanningTimeExceeded {
        limit: novarocks_query_admission::PlanningTimeLimit,
    },
    /// The bounded FE-local drain deadline expired before the attempt
    /// completed. This remains distinct from an ordinary statement deadline.
    CoordinatorDrainDeadlineExceeded {
        timeout_ms: u64,
    },
    ServerShutdown,
}

/// The result of attempting to cancel a statement.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QueryCancellationRequestResult {
    Requested,
    AlreadyRequested(QueryCancellationReason),
}

/// The write capability for one statement cancellation lifetime.
#[derive(Clone, Default)]
pub struct QueryCancellationSource {
    state: Arc<QueryCancellationState>,
}

impl QueryCancellationSource {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn view(&self) -> QueryCancellationView {
        QueryCancellationView {
            decision: None,
            inner: QueryCancellationViewInner::Legacy(Arc::clone(&self.state)),
        }
    }

    pub fn request(&self, reason: QueryCancellationReason) -> QueryCancellationRequestResult {
        let outcome = self.record(reason);
        if outcome == QueryCancellationRequestResult::Requested {
            self.notify();
        }
        outcome
    }

    pub(crate) fn notify(&self) {
        self.state.stop.request_stop();
    }

    pub(crate) fn record(&self, reason: QueryCancellationReason) -> QueryCancellationRequestResult {
        match self.state.reason.set(reason) {
            Ok(()) => QueryCancellationRequestResult::Requested,
            Err(_) => QueryCancellationRequestResult::AlreadyRequested(
                self.state
                    .reason
                    .get()
                    .expect("cancellation reason is present after rejected set")
                    .clone(),
            ),
        }
    }
}

/// A cloned, read-only observation capability for one statement.
///
/// CLS-R2 boundary: the cancellation *authority* (who admits a statement and
/// who trips it) moves to the coordinator; this read-only observation value stays
/// with the aggregate package because `connector` and `server` still observe
/// it. Those consumers leave with CLS-R5 and CLS-R4 respectively.
#[derive(Clone)]
pub struct QueryCancellationView {
    decision: Option<Arc<StatementDecision>>,
    inner: QueryCancellationViewInner,
}

#[derive(Clone)]
enum QueryCancellationViewInner {
    Legacy(Arc<QueryCancellationState>),
    Governed {
        view: crate::cancellation::deadlines::CancellationView,
        timeout_ms: Option<u64>,
    },
}

impl QueryCancellationView {
    pub fn governed(
        view: crate::cancellation::deadlines::CancellationView,
        timeout_ms: Option<u64>,
    ) -> Self {
        Self {
            decision: None,
            inner: QueryCancellationViewInner::Governed { view, timeout_ms },
        }
    }

    pub fn for_statement(decision: Arc<StatementDecision>, timeout_ms: Option<u64>) -> Self {
        let mut view = Self::governed(decision.cancellation().clone(), timeout_ms);
        view.decision = Some(decision);
        view
    }

    /// The business author has selected a final failure. Report it before
    /// any close or residual poll, without waiting for the HTTP observer.
    pub fn fail(&self, error: &crate::session_error::QueryServiceError) {
        if let Some(decision) = &self.decision {
            decision.fail(error.clone());
        }
    }

    /// The caller has completed every access and visibility check of the
    /// statement's own analysis. Work without a client statement tells nobody.
    pub fn publish_references(&self, references: novarocks_sql::compiler::StatementReferences) {
        if let Some(decision) = &self.decision {
            decision.publish_references(references);
        }
    }

    pub fn decision(&self) -> Option<&Arc<StatementDecision>> {
        self.decision.as_ref()
    }

    /// Internal work without a registered statement reports to nobody.
    pub fn rule_statistics_observer(
        &self,
    ) -> Option<Arc<novarocks_sql::compiler::SqlRuleStatisticsObserver>> {
        self.decision
            .as_ref()
            .map(StatementDecision::rule_statistics_observer)
    }

    /// Only registered SQL contexts carry an original publication authority.
    /// A replacement stop source cannot create one.
    pub fn publication(&self) -> Option<crate::api::StatementPublication> {
        self.decision
            .as_ref()
            .map(Arc::downgrade)
            .map(crate::api::StatementPublication)
    }

    #[cfg(test)]
    pub(crate) fn governed_timeout_for_scope(
        &self,
        scope: &crate::cancellation::deadlines::StatementContext,
    ) -> Result<Option<u64>, crate::statement_error::StatementError> {
        match &self.inner {
            QueryCancellationViewInner::Governed { view, timeout_ms } if view.belongs_to(scope) => {
                Ok(governed_timeout_ms(view, *timeout_ms))
            }
            _ => Err(crate::statement_error::StatementError::Conflict),
        }
    }

    /// The already-armed Root deadline, when the request belongs to a governed statement.
    pub fn deadline(&self) -> Option<std::time::Instant> {
        match &self.inner {
            QueryCancellationViewInner::Legacy(_) => None,
            QueryCancellationViewInner::Governed { view, .. } => {
                view.deadline().map(tokio::time::Instant::into_std)
            }
        }
    }

    pub fn stop_token(&self) -> novarocks_resource_api::stop::StopToken {
        match &self.inner {
            QueryCancellationViewInner::Legacy(state) => state.stop.view(),
            QueryCancellationViewInner::Governed { view, .. } => view.stop_token(),
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.reason().is_some()
    }

    pub fn reason(&self) -> Option<QueryCancellationReason> {
        match &self.inner {
            QueryCancellationViewInner::Legacy(state) => state.reason.get().cloned(),
            QueryCancellationViewInner::Governed { view, timeout_ms } => view
                .reason()
                .map(|reason| governed_reason(reason, governed_timeout_ms(view, *timeout_ms))),
        }
    }

    /// Observes original cancellation without invoking a foreign notification.
    pub(crate) fn check_reason(&self) -> Option<QueryCancellationReason> {
        match &self.inner {
            QueryCancellationViewInner::Legacy(state) => state.reason.get().cloned(),
            QueryCancellationViewInner::Governed { view, timeout_ms } => view
                .check_reason()
                .map(|reason| governed_reason(reason, governed_timeout_ms(view, *timeout_ms))),
        }
    }

    /// Wait for the first cancellation without losing a transition that races
    /// subscription setup.
    pub async fn cancelled(&self) -> QueryCancellationReason {
        match &self.inner {
            QueryCancellationViewInner::Legacy(state) => {
                if let Some(reason) = state.reason.get() {
                    return reason.clone();
                }
                state.stop.view().stopped().await;
                state
                    .reason
                    .get()
                    .expect("reason precedes stop delivery")
                    .clone()
            }
            QueryCancellationViewInner::Governed { view, timeout_ms } => governed_reason(
                view.cancelled().await,
                governed_timeout_ms(view, *timeout_ms),
            ),
        }
    }
}

pub(crate) fn governed_timeout_ms(
    view: &crate::cancellation::deadlines::CancellationView,
    fixed_timeout_ms: Option<u64>,
) -> Option<u64> {
    view.configured_timeout()
        .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
        .or(fixed_timeout_ms)
}

fn governed_reason(
    reason: novarocks_query_admission::CancellationReason,
    timeout_ms: Option<u64>,
) -> QueryCancellationReason {
    match reason {
        novarocks_query_admission::CancellationReason::ClusterMemory(reason) => {
            QueryCancellationReason::ClusterMemory(reason)
        }
        novarocks_query_admission::CancellationReason::ExplicitKill { requester_session } => {
            QueryCancellationReason::ExplicitKill {
                requester_session: crate::session_control::ClientSessionKey::new(requester_session)
                    .expect("registered requester session is nonzero"),
            }
        }
        novarocks_query_admission::CancellationReason::ExplicitKillConnection {
            requester_session,
        } => QueryCancellationReason::ExplicitKillConnection {
            requester_session: crate::session_control::ClientSessionKey::new(requester_session)
                .expect("registered requester session is nonzero"),
        },
        novarocks_query_admission::CancellationReason::ClientCancelRequested => {
            QueryCancellationReason::ClientCancelRequested
        }
        novarocks_query_admission::CancellationReason::ClientDisconnected => {
            QueryCancellationReason::ClientDisconnected
        }
        novarocks_query_admission::CancellationReason::DeadlineExceeded => {
            QueryCancellationReason::DeadlineExceeded {
                timeout_ms: timeout_ms.unwrap_or(0),
            }
        }
        novarocks_query_admission::CancellationReason::PlanningTimeExceeded { limit } => {
            QueryCancellationReason::PlanningTimeExceeded { limit }
        }
        novarocks_query_admission::CancellationReason::CoordinatorDrainDeadlineExceeded => {
            QueryCancellationReason::CoordinatorDrainDeadlineExceeded {
                timeout_ms: timeout_ms.unwrap_or(0),
            }
        }
        novarocks_query_admission::CancellationReason::ServerShutdown => {
            QueryCancellationReason::ServerShutdown
        }
        novarocks_query_admission::CancellationReason::Requested => {
            QueryCancellationReason::ExecutionCancellationRequested
        }
        novarocks_query_admission::CancellationReason::StatementAbandoned => {
            QueryCancellationReason::ExecutionOwnerDropped
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[test]
    fn source_is_first_wins_and_views_keep_the_reason() {
        let source = QueryCancellationSource::new();
        let view = source.view();
        assert!(!view.is_cancelled());
        assert_eq!(
            source.request(QueryCancellationReason::DeadlineExceeded { timeout_ms: 10 }),
            QueryCancellationRequestResult::Requested
        );
        assert_eq!(
            source.request(QueryCancellationReason::ExplicitKillConnection {
                requester_session: crate::session_control::ClientSessionKey::new(9)
                    .expect("nonzero fixture requester"),
            }),
            QueryCancellationRequestResult::AlreadyRequested(
                QueryCancellationReason::DeadlineExceeded { timeout_ms: 10 }
            )
        );
        assert_eq!(
            view.reason(),
            Some(QueryCancellationReason::DeadlineExceeded { timeout_ms: 10 })
        );
    }

    #[test]
    fn concurrent_requests_have_one_winner() {
        let source = Arc::new(QueryCancellationSource::new());
        let mut workers = Vec::new();
        for session_key in 1..=16 {
            let source = Arc::clone(&source);
            #[expect(
                clippy::disallowed_methods,
                reason = "This test owns and joins concurrent cancellation observers to check the original first-winner result."
            )]
            workers.push(std::thread::spawn(move || {
                source.request(QueryCancellationReason::ExplicitKill {
                    requester_session: crate::session_control::ClientSessionKey::new(session_key)
                        .expect("nonzero fixture requester"),
                })
            }));
        }
        let requested = workers
            .into_iter()
            .filter_map(|worker| match worker.join().expect("request worker") {
                QueryCancellationRequestResult::Requested => Some(()),
                QueryCancellationRequestResult::AlreadyRequested(_) => None,
            })
            .count();
        assert_eq!(requested, 1);
        assert!(source.view().is_cancelled());
    }

    #[tokio::test]
    async fn async_observer_sees_completion_before_subscription() {
        let source = QueryCancellationSource::new();
        let view = source.view();
        source.request(QueryCancellationReason::ServerShutdown);

        assert_eq!(
            view.cancelled().await,
            QueryCancellationReason::ServerShutdown
        );
    }

    #[tokio::test]
    async fn async_observer_wakes_after_subscription() {
        let source = QueryCancellationSource::new();
        let view = source.view();
        #[expect(
            clippy::disallowed_methods,
            reason = "This test owns and joins concurrent cancellation observers to check the original first-winner result."
        )]
        let observer = tokio::spawn(async move { view.cancelled().await });
        tokio::task::yield_now().await;

        source.request(QueryCancellationReason::ClientDisconnected);

        assert_eq!(
            observer.await.expect("cancellation observer"),
            QueryCancellationReason::ClientDisconnected
        );
    }
}
