// SPDX-License-Identifier: Apache-2.0

//! The registry owns the decision after session exit. Inspect the handoff to
//! history and the original decision independently of the protocol conclusion.

use super::*;
use novarocks_query_admission::{
    AdmissionError, ConfigurationManager, DecisionOutcome, ExpansionFailure, GroupSettings,
    QueryPriority, QueueLimit, ResourceGroup, ResourceGroupPath, SchedulingPolicy, SelectedGroup,
    SelectionCriteria, StatementScheduling,
};
use novarocks_query_results::ResultWindowClass;

struct Groups;
struct Binding {
    path: Arc<[String]>,
    depth: usize,
}

impl ConfigurationManager for Groups {
    fn select(
        &self,
        request: SelectionCriteria<'_>,
    ) -> Result<Option<Box<dyn SelectedGroup>>, ExpansionFailure> {
        match request.query_text {
            "missing" => return Err(ExpansionFailure::MissingCapture),
            "empty" => return Err(ExpansionFailure::EmptySegment),
            "unmatched" => return Ok(None),
            _ => {}
        }
        let path: Arc<[String]> = request.query_text.split('/').map(str::to_owned).collect();
        Ok(Some(Box::new(Binding {
            depth: path.len(),
            path,
        })))
    }
}

impl SelectedGroup for Binding {
    fn path(&self) -> ResourceGroupPath {
        ResourceGroupPath::new(self.path.clone(), self.depth)
    }

    fn parent_context(&self) -> Option<Box<dyn SelectedGroup>> {
        (self.depth > 1).then(|| {
            Box::new(Binding {
                path: self.path.clone(),
                depth: self.depth - 1,
            }) as Box<dyn SelectedGroup>
        })
    }

    fn configure(&self) -> Result<GroupSettings, AdmissionError> {
        let name = self.path[self.depth - 1].as_str();
        if matches!(name, "expired" | "late") {
            // Advance the paused clock inside synchronous configuration.
            // No other task runs before the queue or rejection is recorded.
            use futures::FutureExt;
            let delay = if name == "late" { 1 } else { 2 };
            let _ = tokio::time::advance(Duration::from_secs(delay)).now_or_never();
        }
        Ok(GroupSettings {
            hard_concurrency_limit: u32::from(matches!(name, "timed" | "late")),
            soft_concurrency_limit: None,
            max_queued: Some(u32::from(name != "global")),
            scheduling_policy: match name {
                "conflict" | "expired" => Some(SchedulingPolicy::Fair),
                _ => Some(SchedulingPolicy::QueryPriority),
            },
            scheduling_weight: None,
            quotas: Default::default(),
            soft_memory_limit: Default::default(),
            jmx_export: false,
        })
    }
}

fn select(service: &StatementService, path: &str) -> Result<StatementScheduling, AdmissionError> {
    let group = service.admission.select(SelectionCriteria {
        user: "root",
        original_user: "root",
        groups: &[],
        authenticated_user: None,
        source: None,
        client_tags: &Default::default(),
        estimates: Default::default(),
        query_text: path,
        query_type: None,
    })?;
    Ok(StatementScheduling {
        group,
        priority: QueryPriority::DEFAULT,
    })
}

const INTERNAL: ClientQueryFailure = ClientQueryFailure {
    code: 65536,
    name: "GENERIC_INTERNAL_ERROR",
    error_type: "INTERNAL_ERROR",
};
const TIMEOUT: ClientQueryFailure = ClientQueryFailure {
    code: 131075,
    name: "EXCEEDED_TIME_LIMIT",
    error_type: "INSUFFICIENT_RESOURCES",
};

#[tokio::test(start_paused = true)]
async fn only_the_original_admission_refusal_counts_at_first_settlement() {
    use AdmissionError as E;
    let f = Fixture::new(Some(ClientQueryHistoryConfig::default()));
    let service = StatementService::with_manager(Arc::new(Groups), std::task::Waker::wake);
    service.admission.open();
    let waiting = service.statement(None);
    let pending = waiting
        .submit(
            select(&service, "queued").unwrap(),
            None,
            crate::statement_usage::StatementUsageWriter::new().reader(),
        )
        .unwrap();
    assert_eq!(service.admission.snapshot().queued_queries, 1);
    let timeout = E::Cancelled(CancellationReason::DeadlineExceeded);
    for (path, reason, failure) in [
        ("queued/private-marker", E::ParentHasWaiters, INTERNAL),
        ("private-marker/conflict", E::PolicyConflict, INTERNAL),
        (
            "private-marker",
            E::NonLeaf,
            ClientQueryFailure {
                code: 65561,
                name: "INVALID_RESOURCE_GROUP",
                error_type: "INTERNAL_ERROR",
            },
        ),
        (
            "global",
            E::QueryQueueFull(QueueLimit::File { blocked_depth: 1 }),
            ClientQueryFailure {
                code: 131074,
                name: "QUERY_QUEUE_FULL",
                error_type: "INSUFFICIENT_RESOURCES",
            },
        ),
        (
            "private-marker/priority",
            E::NonPositiveQueryPriority,
            INTERNAL,
        ),
        ("private-marker/expired", timeout.clone(), TIMEOUT),
        (
            "closed",
            E::Closed,
            ClientQueryFailure {
                code: 65545,
                name: "SERVER_SHUTTING_DOWN",
                error_type: "INTERNAL_ERROR",
            },
        ),
    ] {
        let before = f.control.client_business().rejected;
        let registration = f.post(None);
        let session = f.session(&registration);
        let mut scheduling = select(&service, path).unwrap();
        if reason == E::NonPositiveQueryPriority {
            scheduling.priority.value = 0;
        }
        if reason == E::Closed {
            service.admission.close();
        }
        let deadline =
            (reason == timeout).then(|| tokio::time::Instant::now() + Duration::from_secs(1));
        let result = f
            .service
            .begin_queued_governed_query_statement_with_result(
                session.token(),
                &service,
                deadline,
                None,
                None,
                ResultWindowClass::Client,
                scheduling,
            )
            .await;
        let error = match result {
            Err(GovernedQueryStatementBeginError::Admission(error)) => error,
            _ => panic!("expected an admission refusal for {path}"),
        };
        assert_eq!(error, StatementError::from(reason.clone()));
        assert!(!format!("{error} {error:?}").contains("private-marker"));
        let row = f.observe(&registration, 3);
        let facts = row.admission.unwrap();
        assert_eq!(
            facts.group().map(ResourceGroupPath::segments),
            (reason != E::Closed)
                .then(|| path.split('/').map(str::to_owned).collect::<Vec<_>>())
                .as_deref()
        );
        let (actual, at) = facts.rejection().unwrap();
        assert_eq!(actual, &reason);
        let decision = registration.decision().unwrap();
        assert_eq!(
            decision.place.outcome(),
            DecisionOutcome::Failed(reason.clone(), at)
        );
        if let Some(deadline) = deadline {
            assert_eq!(at, deadline);
            assert_eq!(row.queued, Duration::from_secs(1));
        }
        assert_eq!(row.resource_group_wait, Duration::ZERO);
        assert!(facts.queued_at().is_none() && facts.dequeued_at().is_none());
        assert!(facts.granted_at().is_none() && facts.released_at().is_none());
        drop(decision);
        drop(session);
        assert_eq!(f.control.client_business().rejected, before);
        let expected = ClientQueryConclusion::Failed(failure);
        for proposed in [expected.clone(), ClientQueryConclusion::Finished] {
            assert_eq!(
                f.service
                    .settle_client_query(&registration, proposed, f.at(4)),
                Some(expected.clone())
            );
            assert_eq!(
                f.control.client_business().rejected,
                before + u64::from(reason != timeout)
            );
        }
        assert_eq!(f.observe(&registration, 5).error, Some(failure));
    }
    assert!(matches!(pending.await, Err(E::Closed)));
    assert_eq!(service.admission.snapshot().queued_queries, 0);
    assert_eq!(service.admission.snapshot().admitted_queries, 0);
}

#[tokio::test(start_paused = true)]
async fn bound_deadline_wins_before_submission_or_while_still_in_the_queue() {
    let f = Fixture::with_workload(
        Some(ClientQueryHistoryConfig::default()),
        AdmissionConfig {
            query_concurrency_limit: 1,
            waiting_limit: 1,
        },
    );
    let holder = f.workload.statement(None);
    holder
        .submit(
            StatementScheduling::for_default_group(),
            None,
            crate::statement_usage::StatementUsageWriter::new().reader(),
        )
        .unwrap()
        .await
        .unwrap();
    for queued in [false, true] {
        let registration = f.post(None);
        let session = f.session(&registration);
        let owner = f
            .service
            .begin_governed_query_session_preparation(
                session.token(),
                &f.workload,
                "SELECT 1".into(),
                ResultWindowClass::Client,
                ResourceGroup::Default,
            )
            .unwrap();
        let scope = owner.scope();
        let before = f.observe(&registration, 2);
        tokio::time::advance(Duration::from_secs(10)).await;
        assert!(scope.deadline().is_none());
        let now = tokio::time::Instant::now();
        scope.bind_timeout(Some(Duration::from_secs(1))).unwrap();
        let deadline = now + Duration::from_secs(1);
        assert_eq!(scope.deadline(), Some(deadline));
        let submit = || {
            scope.submit(
                StatementScheduling::for_default_group(),
                Some(ResultWindowClass::Client),
                owner.decision().usage_reader(),
            )
        };
        let timeout = AdmissionError::Cancelled(CancellationReason::DeadlineExceeded);
        if queued {
            let pending = submit().unwrap();
            assert_eq!(f.workload.admission.snapshot().queued_queries, 1);
            tokio::time::advance(Duration::from_secs(2)).await;
            let at = tokio::time::Instant::now();
            let original = f
                .service
                .observe_client_query(
                    "root",
                    registration.id().as_str(),
                    ClientQueryColumns::default(),
                    ClientQueryTime::new(at.into_std(), SystemTime::now()),
                )
                .unwrap();
            assert_eq!(original.queued, Duration::from_secs(1));
            assert_eq!(original.resource_group_wait, Duration::from_secs(2));
            assert_eq!(original.state, ClientQueryState::Queued);
            assert_eq!(
                scope.place().check_at(at),
                DecisionOutcome::Failed(timeout.clone(), deadline)
            );
            assert_eq!(f.workload.admission.snapshot().queued_queries, 1);
            tokio::time::advance(Duration::from_secs(1)).await;
            scope.propagate();
            assert!(matches!(pending.await, Err(error) if error == timeout));
        } else {
            tokio::time::advance(Duration::from_secs(2)).await;
            assert!(matches!(submit(), Err(error) if error == timeout));
        }
        assert_eq!(f.workload.admission.snapshot().queued_queries, 0);
        assert!(before.admission.unwrap().group().is_none());
        let after = f.observe(&registration, 3);
        assert_eq!(after.queued, Duration::from_secs(u64::from(queued)));
        let facts = after.admission.unwrap();
        assert_eq!(facts.rejection(), Some((&timeout, deadline)));
        assert_eq!(facts.group().is_some(), queued);
        assert_eq!(facts.queued_at(), queued.then_some(now));
        assert_eq!(facts.dequeued_at(), queued.then(tokio::time::Instant::now));
        assert_eq!(
            after.resource_group_wait,
            if queued {
                Duration::from_secs(3)
            } else {
                Duration::ZERO
            }
        );
        assert!(facts.granted_at().is_none());
        drop(owner);
        drop(session);
        f.service.settle_client_query(
            &registration,
            ClientQueryConclusion::Failed(TIMEOUT),
            f.at(4),
        );
        let history = f.observe(&registration, 5);
        assert_eq!(history.state, ClientQueryState::Failed);
        assert_eq!(history.queued, after.queued);
        assert_eq!(history.resource_group_wait, after.resource_group_wait);
        assert_eq!(f.control.client_business().rejected, 0);
    }
    assert!(holder.settle());
}

#[test]
fn history_takes_a_new_snapshot_after_the_original_permit_returns() {
    let f = Fixture::new(Some(ClientQueryHistoryConfig::default()));
    let registration = f.post(None);
    let lease = f.session(&registration);
    let owner = f.begin(lease.token()).unwrap();
    drop(owner);
    drop(lease);
    // Keep the notification tail local so the two observations straddle it.
    let decision = f
        .control
        .lock()
        .client_queries
        .active
        .get_mut(registration.id())
        .unwrap()
        .decision
        .take()
        .unwrap();
    decision.freeze_silent();
    f.service
        .settle_client_query(&registration, user_canceled(), f.at(3));
    let before = f.observe(&registration, 4);
    assert_eq!(before.state, ClientQueryState::Failed);
    assert_eq!(f.workload.admission.snapshot().admitted_queries, 1);
    decision.publish_settlement();
    assert_eq!(f.workload.admission.snapshot().admitted_queries, 0);
    assert!(before.admission.unwrap().released_at().is_none());
    assert!(
        f.observe(&registration, 5)
            .admission
            .unwrap()
            .released_at()
            .is_some()
    );
}

#[test]
fn selection_and_session_failures_do_not_count_as_admission_refusals() {
    let f = Fixture::new(Some(ClientQueryHistoryConfig::default()));
    let service = StatementService::with_manager(Arc::new(Groups), std::task::Waker::wake);
    service.admission.open();
    let before = f.control.client_business().rejected;
    for (path, reason, failure) in [
        (
            "missing",
            AdmissionError::Expansion(ExpansionFailure::MissingCapture),
            INTERNAL,
        ),
        (
            "empty",
            AdmissionError::Expansion(ExpansionFailure::EmptySegment),
            INTERNAL,
        ),
        (
            "unmatched",
            AdmissionError::NoMatchingGroup,
            ClientQueryFailure {
                code: 31,
                name: "QUERY_REJECTED",
                error_type: "USER_ERROR",
            },
        ),
    ] {
        let registration = f.post(None);
        let session = f.session(&registration);
        assert!(matches!(select(&service, path), Err(error) if error == reason));
        drop(session);
        let failed = ClientQueryConclusion::Failed(failure);
        assert_eq!(
            f.service
                .settle_client_query(&registration, failed.clone(), f.at(4)),
            Some(failed)
        );
        assert!(f.observe(&registration, 5).admission.is_none());
        assert_eq!(f.control.client_business().rejected, before);
    }
    for (code, name) in [(14, "INVALID_SESSION_PROPERTY"), (4, "PERMISSION_DENIED")] {
        let registration = f.post(None);
        let session = f.session(&registration);
        let owner = f
            .service
            .begin_governed_query_session_preparation(
                session.token(),
                &service,
                "SELECT 1".into(),
                ResultWindowClass::Client,
                select(&service, "unsubmitted").unwrap().group,
            )
            .unwrap();
        drop(owner);
        drop(session);
        let failure = ClientQueryConclusion::Failed(ClientQueryFailure {
            code,
            name,
            error_type: "USER_ERROR",
        });
        assert_eq!(
            f.service
                .settle_client_query(&registration, failure.clone(), f.at(4)),
            Some(failure)
        );
        assert!(
            f.observe(&registration, 5)
                .admission
                .unwrap()
                .group()
                .is_none()
        );
        assert_eq!(f.control.client_business().rejected, before);
    }
    assert_eq!(service.admission.snapshot(), Default::default());
}

#[test]
fn drain_counts_registration_and_first_claim_without_an_admission_request() {
    let f = Fixture::new(None);
    let registration = f.post(None);
    let before = f.control.client_business().rejected;
    f.control.close_client_claims();
    assert!(matches!(
        f.service.claim_client_query(&registration, f.at(1)),
        ClientQueryStart::Draining
    ));
    assert_eq!(f.control.client_business().rejected, before + 1);
    assert!(matches!(
        f.service.register_client_query(
            f.service.mint_client_query_id(),
            crate::identity::StatementIdentity::declared("root").unwrap(),
            Default::default(),
            None,
            f.at(2),
        ),
        Err(QueryControlError::Draining)
    ));
    assert_eq!(f.control.client_business().rejected, before + 2);
    f.service
        .settle_client_query(&registration, user_canceled(), f.at(3));
    assert_eq!(f.control.client_business().rejected, before + 2);
}

#[tokio::test(start_paused = true)]
async fn dispatch_clock_ends_on_claim_or_prior_management_cancel() {
    use tokio::time::{Instant, advance};
    let seconds = Duration::from_secs;
    for file in [false, true] {
        for cancel in [false, true] {
            let f = Fixture::with_workload(
                Some(ClientQueryHistoryConfig::default()),
                AdmissionConfig {
                    query_concurrency_limit: 1,
                    waiting_limit: 1,
                },
            );
            let service = if file {
                let service =
                    StatementService::with_manager(Arc::new(Groups), std::task::Waker::wake);
                service.admission.open();
                service
            } else {
                f.workload.clone()
            };
            let scheduling = || {
                if file {
                    select(&service, "timed").unwrap()
                } else {
                    StatementScheduling::for_default_group()
                }
            };
            let holder = service.statement(None);
            holder
                .submit(
                    scheduling(),
                    None,
                    crate::statement_usage::StatementUsageWriter::new().reader(),
                )
                .unwrap()
                .await
                .unwrap();
            let registration = f.post(None);
            advance(seconds(2)).await;
            let session = f.session(&registration);
            advance(seconds(1)).await;
            let now = || ClientQueryTime::new(Instant::now().into_std(), SystemTime::now());
            let observe = || {
                f.service
                    .observe_client_query(
                        "root",
                        registration.id().as_str(),
                        ClientQueryColumns::default(),
                        now(),
                    )
                    .unwrap()
            };
            let mut next = Box::pin(f.service.begin_queued_governed_query_statement_with_result(
                session.token(),
                &service,
                None,
                None,
                None,
                ResultWindowClass::Client,
                scheduling(),
            ));
            assert!(futures::poll!(&mut next).is_pending());
            advance(seconds(3)).await;
            let row = observe();
            assert_eq!(
                (row.queued, row.resource_group_wait),
                (seconds(3), seconds(3))
            );
            advance(seconds(2)).await;
            assert!(holder.settle());
            advance(seconds(1)).await;
            let row = observe();
            assert_eq!(row.state, ClientQueryState::Queued);
            assert_eq!(
                (row.queued, row.resource_group_wait),
                (seconds(6), seconds(5))
            );
            let counts = service.admission.snapshot();
            assert_eq!((counts.admitted_queries, counts.queued_queries), (1, 0));
            if cancel {
                let receipt = f
                    .service
                    .request_query_cancellation(
                        registration.id().as_str(),
                        ManagementCancellationRequest::Cancel {
                            user: "root".into(),
                        },
                        now(),
                    )
                    .unwrap()
                    .unwrap();
                advance(seconds(1)).await;
                let row = observe();
                assert_eq!(row.state, ClientQueryState::Queued);
                assert_eq!(row.queued, seconds(6));
                assert!(next.await.is_err());
                assert_eq!(
                    f.service
                        .settle_client_query(&registration, user_canceled(), now()),
                    Some(ClientQueryConclusion::ManagementCancellation(receipt))
                );
            } else {
                advance(seconds(1)).await;
                let owner = next.await.unwrap();
                advance(seconds(2)).await;
                let row = observe();
                assert_eq!(row.state, ClientQueryState::WaitingForResources);
                assert_eq!(
                    (row.queued, row.resource_group_wait),
                    (seconds(7), seconds(5))
                );
                drop(owner);
                f.service
                    .settle_client_query(&registration, user_canceled(), now())
                    .unwrap();
            }
            let row = observe();
            assert_eq!(row.state, ClientQueryState::Failed);
            assert_eq!(row.queued, seconds(if cancel { 6 } else { 7 }));
            assert_eq!(row.resource_group_wait, seconds(5));
            assert_eq!(service.admission.snapshot().admitted_queries, 0);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn prepared_statement_includes_group_configuration_only_in_dispatch_time() {
    use tokio::time::advance;
    let seconds = Duration::from_secs;
    let f = Fixture::new(Some(ClientQueryHistoryConfig::default()));
    let service = StatementService::with_manager(Arc::new(Groups), std::task::Waker::wake);
    service.admission.open();
    let holder = service.statement(None);
    holder
        .submit(
            select(&service, "timed/timed").unwrap(),
            None,
            crate::statement_usage::StatementUsageWriter::new().reader(),
        )
        .unwrap()
        .await
        .unwrap();
    let registration = f.post(None);
    let session = f.session(&registration);
    let owner = f
        .service
        .begin_governed_query_session_preparation(
            session.token(),
            &service,
            "WITH SESSION query_priority = 1 SELECT 1".into(),
            ResultWindowClass::Client,
            select(&service, "timed/late").unwrap().group,
        )
        .unwrap();
    advance(seconds(3)).await;
    let scope = owner.scope();
    scope.bind_timeout(None).unwrap();
    let claim = scope
        .submit(
            select(&service, "timed/late").unwrap(),
            Some(ResultWindowClass::Client),
            owner.decision().admission_usage(),
        )
        .unwrap();
    // Configuration consumed the fourth second. The statement waited
    // until second eight and claimed the grant at second ten.
    advance(seconds(4)).await;
    assert!(holder.settle());
    advance(seconds(2)).await;
    let position = claim.await.unwrap();
    let row = f.observe(&registration, 10_000);
    assert_eq!(row.state, ClientQueryState::WaitingForResources);
    assert_eq!(
        (row.queued, row.resource_group_wait),
        (seconds(7), seconds(4))
    );
    drop((position, owner, session));
    f.service
        .settle_client_query(&registration, user_canceled(), f.at(11_000))
        .unwrap();
    let history = f.observe(&registration, 12_000);
    assert_eq!(history.queued, row.queued);
    assert_eq!(history.resource_group_wait, row.resource_group_wait);
    assert_eq!(service.admission.snapshot().admitted_queries, 0);
}

#[test]
fn statement_facts_are_entered_once_and_leave_with_their_history_row() {
    use novarocks_resource_group_types::QueryType;
    let fixture = Fixture::new(Some(ClientQueryHistoryConfig {
        max_history: 0,
        min_expire_age: Duration::from_millis(10),
        ..Default::default()
    }));
    let properties = |value: &str| [("query_priority".to_owned(), value.to_owned())].into();
    let registration = fixture
        .service
        .register_client_query(
            fixture.service.mint_client_query_id(),
            crate::identity::StatementIdentity::declared("root").unwrap(),
            ClientQuerySubmission {
                client_tags: ["b".to_owned(), "a".to_owned()].into_iter().collect(),
                properties: properties("2"),
                client_address: Some("192.0.2.9".into()),
                ..Default::default()
            },
            None,
            fixture.created,
        )
        .unwrap();
    let facts = registration.facts().unwrap();
    assert_eq!(facts.properties(), &properties("2"));
    assert!(facts.query_type().is_none() && facts.time_zone().is_none());
    assert!(facts.update_type().is_none() && facts.warnings().is_empty());

    let session = |zone, value: &str| ClientQuerySession {
        time_zone: zone,
        properties: properties(value),
    };
    let text: Arc<str> = "SELECT 1".into();
    facts.record_parsed(Some(QueryType::Select), Some(&text));
    facts.record_parsed(Some(QueryType::Insert), Some(&"SELECT 2".into()));
    facts.record_session(session("UTC", "3"));
    assert_eq!(facts.time_zone(), Some("UTC"));
    facts.record_statement_session(session("Asia/Tokyo", "7"));
    facts.record_statement_session(session("UTC", "8"));
    facts.record_update_type(None);
    facts.record_update_type(Some("INSERT"));
    facts.record_update_type(Some("DELETE"));
    assert_eq!(facts.query_type(), Some(QueryType::Select));
    assert_eq!(facts.prepared_text(), Some("SELECT 1"));
    assert_eq!(facts.time_zone(), Some("Asia/Tokyo"));
    assert_eq!(facts.properties(), &properties("7"));
    assert_eq!(facts.update_type(), Some("INSERT"));
    assert!(!format!("{facts:?}").contains("192.0.2.9"));

    let weak = Arc::downgrade(&facts);
    drop(facts);
    fixture
        .service
        .settle_client_query(&registration, user_canceled(), fixture.at(1))
        .unwrap();
    let status = fixture.service.client_query_history_status().unwrap();
    assert_eq!(status.rows, 1);
    assert!(status.facts_bytes > "SELECT 1".len());
    let ClientQueryDetailLookup::Found(detail) = fixture.service.observe_client_query_detail(
        "root",
        registration.id().as_str(),
        false,
        fixture.at(2),
    ) else {
        panic!("history keeps the statement");
    };
    assert!(Arc::ptr_eq(&detail.facts, &weak.upgrade().unwrap()));
    assert!(
        detail.observation.finishing.is_none(),
        "a query that never succeeded has no finishing time"
    );
    drop(detail);
    let status = fixture
        .service
        .evict_client_query_history(fixture.at(20).monotonic);
    assert_eq!((status.rows, status.facts_bytes), (0, 0));
    assert!(weak.upgrade().is_none() && registration.facts().is_none());
}
