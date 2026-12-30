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

use super::*;
use crate::cancellation::deadlines::StatementService;
use crate::session_control::{
    GovernedQueryStatementBeginError, GovernedStatementVisibilitySealOutcome, QueryControlPort,
    QueryControlService,
};
use novarocks_query_admission::{AdmissionConfig, CancellationReason};

struct Fixture {
    control: Arc<QueryApplicationControl>,
    service: QueryControlService,
    workload: StatementService,
    created: ClientQueryTime,
}

impl Fixture {
    fn new(history: Option<ClientQueryHistoryConfig>) -> Self {
        Self::with_workload(history, AdmissionConfig::default())
    }

    fn with_workload(history: Option<ClientQueryHistoryConfig>, config: AdmissionConfig) -> Self {
        let process = novarocks_cluster_types::testkit::coordinator_process_id();
        let control = Arc::new(match history {
            Some(history) => QueryApplicationControl::with_client_query_history(process, history),
            None => QueryApplicationControl::new(process),
        });
        let service = QueryControlService::new(Arc::clone(&control) as Arc<dyn QueryControlPort>);
        let workload = StatementService::new(config, std::task::Waker::wake).unwrap();
        workload.admission.open();
        Self {
            control,
            service,
            workload,
            created: ClientQueryTime::now(),
        }
    }

    fn at(&self, millis: u64) -> ClientQueryTime {
        let delay = Duration::from_millis(millis);
        ClientQueryTime::new(
            self.created.monotonic + delay,
            self.created.wall_clock + delay,
        )
    }

    fn post(&self, text: Option<&ClientQueryText>) -> ClientQueryRegistration {
        self.service
            .register_client_query(
                self.service.mint_client_query_id(),
                crate::identity::StatementIdentity::declared("root").unwrap(),
                ClientQuerySubmission {
                    source: Some("JDBC".into()),
                    ..Default::default()
                },
                text,
                self.created,
            )
            .unwrap()
    }

    fn claim(&self, registration: &ClientQueryRegistration) -> ClientQueryClaim {
        match self.service.claim_client_query(registration, self.at(1)) {
            ClientQueryStart::Claimed(claim) => claim,
            _ => panic!("client query must be claimed once"),
        }
    }

    fn session(
        &self,
        registration: &ClientQueryRegistration,
    ) -> crate::session_control::QuerySessionLease {
        let claim = self.claim(registration);
        self.service
            .register_claimed_session(
                SessionIdentity::client_statement(
                    registration.id().clone(),
                    crate::identity::StatementIdentity::declared("root").unwrap(),
                ),
                claim,
            )
            .unwrap()
    }

    fn requester(&self, user: &str) -> SessionToken {
        let requester = self
            .control
            .register_session(SessionIdentity::client_statement(
                self.control.mint_client_query_id(),
                crate::identity::StatementIdentity::declared(user).unwrap(),
            ))
            .unwrap();
        self.control.begin_statement(requester).unwrap();
        requester
    }

    fn begin(
        &self,
        session: SessionToken,
    ) -> Result<crate::session_control::GovernedQueryStatementOwner, GovernedQueryStatementBeginError>
    {
        self.service.begin_governed_query_statement(
            session,
            &self.workload.clone(),
            None,
            None,
            None,
        )
    }

    fn observe(&self, registration: &ClientQueryRegistration, at: u64) -> ClientQueryObservation {
        self.service
            .observe_client_query(
                "root",
                registration.id().as_str(),
                ClientQueryColumns::default(),
                self.at(at),
            )
            .unwrap()
    }
}

fn user_canceled() -> ClientQueryConclusion {
    ClientQueryConclusion::Failed(USER_CANCELED)
}

#[test]
fn a_claim_requires_the_registered_method_and_group_snapshot() {
    use crate::identity::{AuthenticationMethod, StatementIdentity};
    let fixture = Fixture::new(None);
    let mut password = StatementIdentity::declared("alice").unwrap();
    Arc::make_mut(&mut password).secure = true;
    Arc::make_mut(&mut password).method = AuthenticationMethod::Password;
    let mut insecure = password.clone();
    Arc::make_mut(&mut insecure).method = AuthenticationMethod::Insecure;
    let mut updated = password.clone();
    Arc::make_mut(&mut updated).effective =
        novarocks_connector_types::ConnectorIdentity::new("alice", vec!["sales".into()]).unwrap();
    for changed in [insecure, updated] {
        let id = fixture.service.mint_client_query_id();
        let original = fixture
            .service
            .register_client_query(
                id.clone(),
                password.clone(),
                Default::default(),
                None,
                fixture.created,
            )
            .unwrap();
        let claim = fixture.claim(&original);
        for pruned in [false, true] {
            assert!(matches!(
                fixture.service.observe_client_query_detail(
                    "bob",
                    id.as_str(),
                    pruned,
                    fixture.at(1)
                ),
                ClientQueryDetailLookup::Found(_)
            ));
        }
        let session = SessionIdentity::client_statement(id, changed);
        assert!(matches!(
            fixture.service.register_claimed_session(session, claim),
            Err(QueryControlError::StaleSession)
        ));
        // Inspect the original registration after the consumed claim failed.
        let state = fixture.control.lock();
        let live = state.client_queries.active.get(original.id()).unwrap();
        assert!(live.session.is_none());
        assert!(Arc::ptr_eq(live.registration.statement(), &password));
    }
}

#[test]
fn operation_identity_belongs_to_the_original_active_statement() {
    let fixture = Fixture::new(None);
    let id = fixture.service.mint_client_query_id();
    let mut identity = crate::identity::StatementIdentity::declared("alice").unwrap();
    Arc::make_mut(&mut identity).effective =
        novarocks_connector_types::ConnectorIdentity::new("alice", vec!["sales".into()]).unwrap();
    let registration = fixture
        .service
        .register_client_query(
            id.clone(),
            identity.clone(),
            Default::default(),
            None,
            fixture.created,
        )
        .unwrap();
    let lease = fixture
        .service
        .register_claimed_session(
            SessionIdentity::client_statement(id, identity.clone()),
            fixture.claim(&registration),
        )
        .unwrap();
    let statement = fixture.begin(lease.token()).unwrap();
    let token = statement.token();
    assert_eq!(
        fixture.control.statement_connector_identity(token),
        Some(identity.effective.clone())
    );
    let stale = StatementToken::new(token.session(), token.generation() + 1);
    assert_eq!(fixture.control.statement_connector_identity(stale), None);
    drop(statement);
    assert_eq!(fixture.control.statement_connector_identity(token), None);
}

use futures::FutureExt;
use novarocks_access_control::{AccessError, AccessSubject, StatementAccess, SystemAction};
use novarocks_access_control_testkit::{Call, TestPolicy};

fn access(user: &str, policy: Arc<TestPolicy>) -> StatementAccess {
    StatementAccess {
        subject: AccessSubject::new(user, vec![]).unwrap(),
        policy,
    }
}

fn unrestricted(user: &str) -> StatementAccess {
    access(user, Arc::new(TestPolicy::default()))
}

fn restricted(user: &str) -> StatementAccess {
    let policy = Arc::new(TestPolicy::default());
    policy.decide(|subject, call| match call {
        Call::System(SystemAction::ViewQueryOwnedBy(_)) if subject.user().as_ref() == "monitor" => {
            Ok(())
        }
        _ => Err(AccessError::Denied("restricted".into())),
    });
    access(user, policy)
}

// Synchronous lifecycle fixtures use only policies with immediately ready futures.
impl QueryControlService {
    fn observe_client_query(
        &self,
        user: &str,
        id: &str,
        columns: ClientQueryColumns,
        now: ClientQueryTime,
    ) -> Option<ClientQueryObservation> {
        self.visible_client_queries(
            &unrestricted(user),
            Some(&std::collections::BTreeSet::from([id.to_owned()])),
            None,
            1,
            columns,
            now,
        )
        .now_or_never()
        .unwrap()
        .unwrap()
        .0
        .pop()
    }
    fn next_client_query(
        &self,
        user: &str,
        after: Option<&str>,
        columns: ClientQueryColumns,
        now: ClientQueryTime,
    ) -> Option<ClientQueryObservation> {
        self.visible_client_queries(&unrestricted(user), None, after, 1, columns, now)
            .now_or_never()
            .unwrap()
            .unwrap()
            .0
            .pop()
    }
    fn observe_client_query_detail(
        &self,
        user: &str,
        id: &str,
        pruned: bool,
        now: ClientQueryTime,
    ) -> ClientQueryDetailLookup {
        self.visible_query_detail(&unrestricted(user), id, pruned, now)
            .now_or_never()
            .unwrap()
            .unwrap()
    }
    fn request_query_cancellation(
        &self,
        target: &str,
        request: ManagementCancellationRequest,
        now: ClientQueryTime,
    ) -> Result<Option<Arc<ManagementCancellationReceipt>>, KillClientQueryError> {
        let checked = self
            .authorize_query_cancellation(&unrestricted("root"), target, request, now)
            .now_or_never()
            .unwrap()?;
        self.cancel_authorized_query(checked, now)
    }
    fn kill_client_query(
        &self,
        requester: SessionToken,
        target: &str,
        message: Option<&str>,
        now: ClientQueryTime,
    ) -> Result<Arc<ManagementCancellationReceipt>, KillClientQueryError> {
        self.request_query_cancellation(
            target,
            ManagementCancellationRequest::SqlKill {
                requester,
                message: message.map(Box::from),
            },
            now,
        )?
        .ok_or(KillClientQueryError::NotRunning)
    }
}

#[tokio::test]
async fn view_and_kill_are_independent_and_rechecked_after_a_live_query_finishes() {
    let fixture = Fixture::new(Some(ClientQueryHistoryConfig::default()));
    let service = &fixture.service;
    let target = fixture.post(None);
    let id = target.id().as_str();
    let policy = Arc::new(TestPolicy::default());
    let monitor = access("monitor", policy.clone());
    let owner = access("root", policy.clone());
    let now = fixture.created;
    let cancel = || ManagementCancellationRequest::Cancel {
        user: "monitor".into(),
    };
    policy.decide(|_, _| Err(AccessError::Denied("restricted".into())));
    assert!(matches!(
        service
            .visible_query_detail(&owner, id, false, now)
            .await
            .unwrap(),
        ClientQueryDetailLookup::Found(_)
    ));
    assert_eq!(
        service
            .visible_client_queries(&owner, None, None, 10, ClientQueryColumns::default(), now)
            .await
            .unwrap()
            .0
            .len(),
        1
    );
    assert!(policy.calls().is_empty());
    assert!(matches!(
        service
            .authorize_query_cancellation(&monitor, id, cancel(), now)
            .await,
        Err(KillClientQueryError::PermissionDenied)
    ));
    assert!(service.client_query_cancellation(&target).is_none());
    let (entered, release) =
        policy.suspend(Call::System(SystemAction::ViewQueryOwnedBy("root".into())));
    let (view, ()) = tokio::join!(
        service.visible_query_detail(&monitor, id, false, now),
        async {
            entered.await.unwrap();
            let other = fixture.post(None);
            for item in [&other, &target] {
                service.settle_client_query(item, ClientQueryConclusion::Finished, fixture.at(1));
            }
            release.send(Ok(())).unwrap();
        }
    );
    let ClientQueryDetailLookup::Found(detail) = view.unwrap() else {
        panic!("missing historical detail")
    };
    assert_eq!(detail.observation.state, ClientQueryState::Finished);
    assert!(matches!(
        service
            .visible_query_detail(&monitor, id, true, now)
            .await
            .unwrap(),
        ClientQueryDetailLookup::Forbidden
    ));
    policy.decide(|_, call| match call {
        Call::System(SystemAction::KillQueryOwnedBy(_)) | Call::Owners(_) => Ok(()),
        _ => Err(AccessError::Denied("restricted".into())),
    });
    let checked = service
        .authorize_query_cancellation(&monitor, id, cancel(), now)
        .await
        .unwrap();
    assert_eq!(
        service.cancel_authorized_query(checked, now),
        Err(KillClientQueryError::NotRunning)
    );
    let rows = service
        .visible_client_queries(&monitor, None, None, 10, ClientQueryColumns::default(), now)
        .await
        .unwrap()
        .0;
    assert_eq!(rows.len(), 2);
    assert_eq!(
        policy.calls().last().unwrap().1,
        Call::Owners(["root".to_owned()].into())
    );
    policy.decide(|_, _| Err(AccessError::SourceUnavailable("offline".into())));
    assert!(matches!(
        service
            .authorize_query_cancellation(&monitor, id, cancel(), now)
            .await,
        Err(KillClientQueryError::Authorization(
            AccessError::SourceUnavailable(_)
        ))
    ));
    assert!(matches!(
        service
            .visible_client_queries(&monitor, None, None, 10, ClientQueryColumns::default(), now)
            .await,
        Err(AccessError::SourceUnavailable(_))
    ));
}

#[test]
fn client_query_lifecycle_repeated_get_accepts_only_the_original_claim() {
    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let id = registration.id();
    assert!(
        fixture
            .control
            .current_session_for_client_query(id.as_str())
            .is_none()
    );
    let claim = fixture.claim(&registration);
    assert!(matches!(
        fixture
            .service
            .claim_client_query(&registration, fixture.at(2)),
        ClientQueryStart::Unavailable
    ));
    assert!(!fixture.service.withdraw_client_query(&registration));
    let identity = SessionIdentity::client_statement(
        id.clone(),
        crate::identity::StatementIdentity::declared("root").unwrap(),
    );
    assert!(matches!(
        fixture.service.register_session(identity.clone()),
        Err(QueryControlError::ClientQueryIdInUse)
    ));
    let lease = fixture
        .service
        .register_claimed_session(identity, claim)
        .unwrap();
    assert_eq!(
        fixture
            .control
            .current_session_for_client_query(id.as_str()),
        Some(lease.token())
    );
    drop(lease);
    assert!(
        fixture
            .control
            .current_session_for_client_query(id.as_str())
            .is_none()
    );
    assert_eq!(
        fixture.service.settle_client_query(
            &registration,
            ClientQueryConclusion::Finished,
            fixture.at(3)
        ),
        Some(ClientQueryConclusion::Finished)
    );
    assert_eq!(
        fixture
            .service
            .settle_client_query(&registration, user_canceled(), fixture.at(4)),
        Some(ClientQueryConclusion::Finished)
    );
    let foreign = Fixture::new(None);
    assert_eq!(
        foreign
            .service
            .settle_client_query(&registration, user_canceled(), foreign.at(4)),
        None
    );
}

#[tokio::test]
async fn client_query_lifecycle_queued_kill_one_winner_and_original_receipt() {
    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let requester = fixture.requester("guest");
    let kill = |requester, target, message| {
        fixture
            .service
            .kill_client_query(requester, target, message, fixture.at(2))
    };
    assert_eq!(
        kill(requester, "not_a_real_query", None),
        Err(KillClientQueryError::NotFound)
    );
    assert_eq!(
        kill(requester, "NoT_a_real_query", None),
        Err(KillClientQueryError::InvalidId)
    );
    let receipt = kill(requester, registration.id().as_str(), Some("cancel test")).unwrap();
    assert_eq!(receipt.cut(), ManagementCancellationCut::Registered);
    assert_eq!(receipt.query_id(), registration.id());
    assert_eq!(receipt.user(), "guest");
    assert_eq!(receipt.requester(), Some(requester));
    assert_eq!(receipt.message(), Some("cancel test"));
    registration.cancellation_requested().await;
    assert!(matches!(
        fixture
            .service
            .claim_client_query(&registration, fixture.at(3)),
        ClientQueryStart::Cancelled
    ));
    assert!(!fixture.service.request_unstarted_client_cancel(
        &registration,
        QueryCancellationReason::ClientDisconnected
    ));
    assert_eq!(
        kill(
            requester,
            registration.id().as_str(),
            Some("different cause")
        ),
        Err(KillClientQueryError::NotRunning)
    );
    assert_eq!(
        fixture
            .service
            .settle_client_query(&registration, user_canceled(), fixture.at(6)),
        Some(ClientQueryConclusion::ManagementCancellation(receipt))
    );
}

#[test]
fn client_query_lifecycle_kill_across_claimed_session_prevents_work_install() {
    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let lease = fixture.session(&registration);
    let requester = fixture.requester("root");
    let receipt = fixture
        .service
        .kill_client_query(requester, registration.id().as_str(), None, fixture.at(2))
        .unwrap();
    assert_eq!(receipt.cut(), ManagementCancellationCut::Claimed);
    assert!(matches!(
        fixture.begin(lease.token()),
        Err(GovernedQueryStatementBeginError::QueryControl(
            QueryControlError::ClientQueryCancelled
        ))
    ));
    assert_eq!(fixture.workload.admission.snapshot().admitted_queries, 0);
}

#[tokio::test]
async fn client_query_lifecycle_work_stop_and_management_receipt_stay_together() {
    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let lease = fixture.session(&registration);
    let statement = fixture.begin(lease.token()).unwrap();
    let token = statement.token();
    let requester = fixture.requester("root");
    let original_reason = CancellationReason::ExplicitKill {
        requester_session: requester.key().get(),
    };
    let receipt = std::thread::scope(|scope| {
        let kill = scope.spawn(|| {
            fixture
                .service
                .kill_client_query(
                    requester,
                    registration.id().as_str(),
                    Some("work stopped"),
                    fixture.at(2),
                )
                .unwrap()
        });
        let observed = statement.cancellation();
        // This observer starts from Work's original stop signal. It must see
        // the complete accepted receipt even if Work wakes before publication.
        futures::executor::block_on(observed.cancelled());
        assert_eq!(observed.reason(), Some(original_reason));
        let Some(ClientQueryCancellation::Management(receipt)) =
            fixture.service.client_query_cancellation(&registration)
        else {
            panic!("Work stop must resolve the original managed receipt");
        };
        assert!(Arc::ptr_eq(&receipt, &kill.join().unwrap()));
        receipt
    });
    assert_eq!(receipt.cut(), ManagementCancellationCut::Statement(token));
    assert_eq!(receipt.message(), Some("work stopped"));
    drop(statement);
    assert_eq!(
        fixture
            .service
            .settle_client_query(&registration, user_canceled(), fixture.at(3)),
        Some(ClientQueryConclusion::ManagementCancellation(receipt))
    );
}

#[test]
fn client_query_lifecycle_sealed_work_can_still_fail_client_delivery() {
    let fixture = Fixture::new(Some(ClientQueryHistoryConfig::default()));
    let registration = fixture.post(None);
    let lease = fixture.session(&registration);
    let requester = fixture.requester("root");
    let statement = fixture.begin(lease.token()).unwrap();
    assert_eq!(
        fixture
            .control
            .seal_governed_statement_visibility(statement.token()),
        GovernedStatementVisibilitySealOutcome::Sealed
    );
    assert_eq!(
        fixture.observe(&registration, 2).state,
        ClientQueryState::Finishing
    );
    assert_eq!(
        fixture.service.kill_client_query(
            requester,
            registration.id().as_str(),
            None,
            fixture.at(2)
        ),
        Err(KillClientQueryError::NotRunning)
    );
    assert!(statement.cancellation().reason().is_none());
    fixture
        .service
        .settle_client_query(&registration, user_canceled(), fixture.at(3))
        .unwrap();
    let observation = fixture.observe(&registration, 4);
    assert_eq!(observation.state, ClientQueryState::Failed);
    assert_eq!(observation.error, user_canceled().failure());
    assert!(statement.cancellation().reason().is_none());
    drop(statement);
}

#[test]
fn recent_query_history_expires_while_readers_hold_the_original_text() {
    let fixture = Fixture::new(Some(ClientQueryHistoryConfig {
        max_history: 0,
        min_expire_age: Duration::from_millis(9),
        ..Default::default()
    }));
    let original = ClientQueryText::new("SELECT 1".into());
    let backing = Arc::downgrade(&original.0);
    let registration = fixture.post(Some(&original));
    let mut wake = fixture.service.subscribe_client_query_history().unwrap();
    let text_column = ClientQueryColumns {
        query: true,
        ..Default::default()
    };
    let get_text = |at| {
        fixture
            .service
            .observe_client_query(
                "root",
                registration.id().as_str(),
                text_column,
                fixture.at(at),
            )
            .unwrap()
            .query
            .unwrap()
    };
    assert_eq!(Arc::strong_count(&original.0), 1);
    assert!(fixture.observe(&registration, 1).query.is_none());
    assert_eq!(Arc::strong_count(&original.0), 1);
    let alias = get_text(2);
    assert!(Arc::ptr_eq(&alias.0, &original.0));
    fixture
        .service
        .touch_client_query(&registration, fixture.at(3));
    fixture
        .service
        .settle_client_query(
            &registration,
            ClientQueryConclusion::Finished,
            fixture.at(4),
        )
        .unwrap();
    assert!(wake.has_changed().unwrap());
    assert_eq!(*wake.borrow_and_update(), Some(fixture.at(13).monotonic));
    drop(original);
    let late_alias = get_text(12);
    assert!(Arc::ptr_eq(&alias.0, &late_alias.0));
    assert_eq!(
        fixture.observe(&registration, 12).last_heartbeat,
        Some(fixture.at(3).wall_clock)
    );
    assert_eq!(
        fixture
            .service
            .evict_client_query_history(fixture.at(13).monotonic)
            .rows,
        0
    );
    assert_eq!(*wake.borrow_and_update(), None);
    assert_eq!(alias.as_str(), "SELECT 1");
    assert!(matches!(
        fixture.service.observe_client_query_detail(
            "root",
            registration.id().as_str(),
            false,
            fixture.at(14),
        ),
        ClientQueryDetailLookup::Missing
    ));
    drop(late_alias);
    assert_eq!(backing.strong_count(), 1);
    drop(alias);
    assert!(backing.upgrade().is_none());
    assert_eq!(
        fixture
            .service
            .settle_client_query(&registration, user_canceled(), fixture.at(17)),
        Some(ClientQueryConclusion::Finished)
    );
}

#[test]
fn recent_query_history_keeps_the_original_detail_for_cross_user_access() {
    let fixture = Fixture::new(Some(ClientQueryHistoryConfig::default()));
    let sql = ClientQueryText::new(format!("SELECT '{}'", "value".repeat(1000)));
    let first = fixture.post(Some(&sql));
    let second = fixture.post(None);
    for (query, elapsed) in [(&first, 2), (&second, 4)] {
        assert_eq!(
            fixture.service.settle_client_query(
                query,
                ClientQueryConclusion::Finished,
                fixture.at(elapsed)
            ),
            Some(ClientQueryConclusion::Finished)
        );
    }
    let lookup = |principal, id: &ClientQueryId| {
        fixture
            .service
            .observe_client_query_detail(principal, id.as_str(), false, fixture.at(5))
    };
    let ClientQueryDetailLookup::Found(row) = lookup("root", first.id()) else {
        panic!("the query owner can read completed history");
    };
    assert_eq!(row.observation.state, ClientQueryState::Finished);
    assert_eq!(row.observation.end, Some(fixture.at(2).wall_clock));
    assert!(Arc::ptr_eq(&row.observation.query.unwrap().0, &sql.0));
    assert!(!row.storage_unavailable);
    let list_row = fixture
        .service
        .next_client_query(
            "another-user",
            None,
            ClientQueryColumns {
                user: true,
                source: true,
                ..Default::default()
            },
            fixture.at(5),
        )
        .unwrap();
    assert_eq!(list_row.query_id.as_str(), first.id().as_str());
    assert_eq!(list_row.source.unwrap().as_str(), "JDBC");
    assert_eq!(list_row.user.unwrap().as_str(), "root");
    assert!(matches!(
        lookup("another-user", first.id()),
        ClientQueryDetailLookup::Found(_)
    ));
    assert!(matches!(
        lookup("root", second.id()),
        ClientQueryDetailLookup::Found(_)
    ));
    let status = fixture.service.client_query_history_status().unwrap();
    assert_eq!(status.rows, 2);
    assert_eq!(status.oldest_finished, Some(fixture.at(2).monotonic));
    let requester = fixture.requester("another-user");
    assert_eq!(
        fixture
            .service
            .kill_client_query(requester, first.id().as_str(), None, fixture.at(5)),
        Err(KillClientQueryError::NotRunning)
    );
}

#[test]
fn recent_query_history_requires_both_count_and_age_in_finish_order() {
    let fixture = Fixture::new(Some(ClientQueryHistoryConfig {
        max_history: 1,
        min_expire_age: Duration::from_millis(10),
        ..Default::default()
    }));
    let first_registered = fixture.post(None);
    let second_registered = fixture.post(None);
    let finish = |registration, at| {
        fixture.service.settle_client_query(
            registration,
            ClientQueryConclusion::Finished,
            fixture.at(at),
        )
    };
    let maintain = |at| {
        fixture
            .service
            .evict_client_query_history(fixture.at(at).monotonic)
    };
    finish(&second_registered, 5).unwrap();
    assert_eq!(maintain(40).rows, 1, "age alone never expires history");
    finish(&first_registered, 12).unwrap();
    assert_eq!(maintain(14).rows, 2, "count alone never expires history");
    assert_eq!(maintain(15).rows, 1);
    assert_eq!(maintain(40).oldest_finished, Some(fixture.at(12).monotonic));
    assert_eq!(
        fixture.observe(&first_registered, 40).state,
        ClientQueryState::Finished
    );

    let zero = Fixture::new(Some(ClientQueryHistoryConfig {
        max_history: 0,
        min_expire_age: Duration::ZERO,
        ..Default::default()
    }));
    let query = zero.post(None);
    zero.service
        .settle_client_query(&query, ClientQueryConclusion::Finished, zero.at(1))
        .unwrap();
    let status = zero.service.client_query_history_status().unwrap();
    assert_eq!(status.rows, 0);
}

#[test]
fn client_query_lifecycle_missing_phases_stay_null_and_generation_must_match() {
    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let lease = fixture.session(&registration);
    let statement = fixture.control.begin_statement(lease.token()).unwrap();
    let token = statement.token();
    let queued = fixture.observe(&registration, 5);
    assert!(queued.analysis.is_none());
    assert!(queued.planning.is_none());
    assert_eq!(queued.claimed, Some(fixture.at(1).wall_clock));
    assert_eq!(queued.queued, Duration::ZERO);
    assert_eq!(queued.resource_group_wait, Duration::ZERO);
    assert!(queued.admission.is_none());
    assert!(fixture.service.record_client_query_event(
        token,
        ClientQueryEvent::Admitted,
        fixture.at(2),
    ));
    assert!(!fixture.service.record_client_query_event(
        StatementToken::new(token.session(), token.generation() + 1),
        ClientQueryEvent::AnalysisStarted,
        fixture.at(1)
    ));
    assert!(fixture.service.record_client_query_event(
        token,
        ClientQueryEvent::AnalysisStarted,
        fixture.at(2)
    ));
    assert!(fixture.service.record_client_query_event(
        token,
        ClientQueryEvent::AnalysisFinished,
        fixture.at(4)
    ));
    let observed = fixture.observe(&registration, 8);
    assert_eq!(observed.queued, Duration::ZERO);
    assert_eq!(observed.state, ClientQueryState::Queued);
    assert_eq!(observed.analysis, Some(Duration::from_millis(2)));
    assert!(observed.planning.is_none());
    assert!(observed.started.is_none());
}

/// This statement plans before it waits, as ANALYZE and OPTIMIZE can.
#[tokio::test]
async fn one_progress_record_gives_the_state_the_start_and_the_planning_time() {
    use crate::statement_workers::{
        StatementWorkers, WorkerRequirement, WorkerWaitPolicy, testkit::TestWorkerTopology,
    };
    use ClientQueryState::{Planning, Running, Starting, WaitingForResources};
    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let lease = fixture.session(&registration);
    let statement = fixture.begin(lease.token()).unwrap();
    let progress = &statement.decision().progress;
    let read = |at| {
        let row = fixture.observe(&registration, at);
        (row.state, row.planning, row.started)
    };
    let ms = |millis| Some(Duration::from_millis(millis));
    let started = Some(fixture.at(5).wall_clock);
    assert_eq!(read(4), (WaitingForResources, None, None));
    progress.enter_planning(fixture.at(5));
    assert_eq!(read(8), (Planning, ms(3), started));
    progress.leave_planning(fixture.at(9));
    assert_eq!(read(20), (Planning, ms(4), started));

    let topology = TestWorkerTopology::new(0);
    let workers = StatementWorkers::new(
        topology.clone(),
        WorkerWaitPolicy::default(),
        None,
        statement.query_cancellation(),
    );
    {
        let ready = workers.ready(WorkerRequirement::One);
        tokio::pin!(ready);
        assert!(futures::poll!(&mut ready).is_pending());
        assert_eq!(read(30), (WaitingForResources, ms(4), started));
    }
    assert_eq!(read(31).0, Planning, "an abandoned wait has ended");
    let ready = workers.ready(WorkerRequirement::One);
    tokio::pin!(ready);
    assert!(futures::poll!(&mut ready).is_pending());
    assert_eq!(read(32).0, WaitingForResources);
    topology.set_active(1);
    ready.await.unwrap();
    assert_eq!(read(33), (Planning, ms(4), started));

    progress.enter_planning(fixture.at(40));
    assert_eq!(read(41), (Planning, ms(5), started));
    progress.leave_planning(fixture.at(42));
    progress.start_scheduling();
    assert_eq!(read(50), (Starting, ms(6), started));
    let usage = statement.decision().usage_writer();
    usage.apply(&Default::default(), false);
    assert_eq!(read(51).0, Starting, "a planned Task runs nothing yet");
    usage.apply(&Default::default(), true);
    assert_eq!(read(52).0, Running);
    // A later computation of the same statement never moves it back.
    progress.enter_planning(fixture.at(60));
    let _waiting = progress.wait_for_workers();
    assert_eq!(read(63), (Running, ms(9), started));
}

#[tokio::test]
async fn every_way_out_of_a_planning_segment_ends_its_time() {
    use novarocks_sql::compiler::SqlCompileError;
    for limit in [None, Some("10m")] {
        let fixture = Fixture::new(None);
        let registration = fixture.post(None);
        let lease = fixture.session(&registration);
        let statement = fixture.begin(lease.token()).unwrap();
        if let Some(limit) = limit {
            statement.decision().freeze_planning_limit(
                novarocks_query_admission::PlanningTimeLimit::new(Duration::from_secs(600), limit),
            );
        }
        let cancellation = statement.query_cancellation();
        let planning = |at| fixture.observe(&registration, at).planning;
        // The clock of the reads is far ahead, so an open segment would show.
        let ended = || {
            let time = planning(60_000).unwrap();
            assert!(time < Duration::from_secs(30), "{limit:?}: {time:?}");
            assert_eq!(planning(120_000), Some(time), "{limit:?}");
        };
        assert!(
            cancellation.charge_planning_cpu().is_none(),
            "no segment is open"
        );
        let planned = cancellation.within_planning_limit(
            async {
                assert_ne!(planning(60_000), planning(120_000));
                Ok::<_, SqlCompileError>(17)
            },
            |error| error,
        );
        assert_eq!(planned.await.unwrap(), 17);
        ended();
        let refused = cancellation.within_planning_limit(
            async { Err::<(), _>(SqlCompileError::InvalidRequest("refused".into())) },
            |error| error,
        );
        assert!(refused.await.is_err());
        ended();
        {
            let abandoned = cancellation.within_planning_limit(
                std::future::pending::<Result<(), SqlCompileError>>(),
                |error| error,
            );
            tokio::pin!(abandoned);
            assert!(futures::poll!(&mut abandoned).is_pending());
            assert_ne!(planning(60_000), planning(120_000));
        }
        ended();
    }
}

#[tokio::test]
async fn planning_charges_the_computing_thread_and_only_inside_a_segment() {
    use crate::planning_cpu::CoordinatorPlanningCpuSource;
    use novarocks_resource_api::thread_cpu_nanos;
    use novarocks_sql::compiler::SqlCompileError;

    fn compute() -> u64 {
        let start = thread_cpu_nanos().unwrap();
        loop {
            let spent = thread_cpu_nanos().unwrap() - start;
            if spent >= 5_000_000 {
                return spent;
            }
        }
    }
    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let lease = fixture.session(&registration);
    let statement = fixture.begin(lease.token()).unwrap();
    let cancellation = statement.query_cancellation();
    let reader = statement.decision().usage_reader();
    let charged = || reader.sample().query.planning_cpu_nanos;
    let mut dispatcher = crate::cpu::DispatchExecutorOwner::new();
    let source = CoordinatorPlanningCpuSource::for_statement(dispatcher.executor(), &cancellation);

    source.evaluate(|| Ok(compute())).await.unwrap().unwrap();
    assert_eq!(charged(), 0, "outside a planning segment");
    let spent = cancellation
        .within_planning_limit(
            async {
                let spent = source.evaluate(|| Ok(compute())).await.unwrap().unwrap();
                let slept = source.evaluate(|| {
                    std::thread::sleep(Duration::from_millis(200));
                    Ok(())
                });
                slept.await.unwrap().unwrap();
                Ok::<_, SqlCompileError>(spent)
            },
            |error| error,
        )
        .await
        .unwrap();
    let planned = charged();
    assert!(planned >= spent, "{planned} < {spent}");
    assert!(
        planned - spent < 150_000_000,
        "a blocked thread uses no CPU"
    );

    // The work before an unwinding failure was still done.
    let segment = statement.decision().progress.plan();
    let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _cpu = cancellation.charge_planning_cpu();
        std::panic::panic_any(compute());
    }))
    .unwrap_err();
    drop(segment);
    assert!(charged() - planned >= *failed.downcast::<u64>().unwrap());
    assert_eq!(
        reader.read().cpu_time_millis,
        0,
        "quotas read Task CPU only"
    );
    drop(source);
    dispatcher
        .shutdown_until(std::time::Instant::now() + Duration::from_secs(20))
        .await
        .unwrap();
}

/// A command has no planning segment, so its start is where it does its work.
#[test]
fn a_command_without_tasks_starts_and_runs_at_its_work() {
    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let lease = fixture.session(&registration);
    let statement = fixture.begin(lease.token()).unwrap();
    let progress = &statement.decision().progress;
    let before = fixture.observe(&registration, 3);
    assert_eq!(before.state, ClientQueryState::WaitingForResources);
    assert!(before.started.is_none());
    progress.begin_execution(fixture.at(4));
    progress.begin_execution(fixture.at(9));
    let running = fixture.observe(&registration, 10);
    assert_eq!(running.state, ClientQueryState::Running);
    assert_eq!(running.started, Some(fixture.at(4).wall_clock));
    assert!(running.planning.is_none());
}

#[test]
fn client_query_lifecycle_scan_keeps_the_original_creation_cut_after_history_transfer() {
    let fixture = Fixture::new(Some(ClientQueryHistoryConfig::default()));
    let first = fixture.post(None);
    let later = fixture
        .service
        .register_client_query(
            fixture.service.mint_client_query_id(),
            crate::identity::StatementIdentity::declared("root").unwrap(),
            Default::default(),
            None,
            fixture.at(10),
        )
        .unwrap();
    let columns = ClientQueryColumns::default();
    let observe = || {
        fixture
            .service
            .next_client_query("root", Some(first.id().as_str()), columns, fixture.at(5))
    };
    assert!(observe().is_none());
    fixture
        .service
        .settle_client_query(&later, ClientQueryConclusion::Finished, fixture.at(11))
        .unwrap();
    assert!(observe().is_none());
    assert!(
        fixture
            .service
            .observe_client_query("root", later.id().as_str(), columns, fixture.at(5))
            .is_none()
    );
    assert!(
        fixture
            .service
            .observe_client_query("root", later.id().as_str(), columns, fixture.at(12))
            .is_some()
    );
}

#[test]
fn client_query_lifecycle_failed_post_withdraws_only_the_unclaimed_registration() {
    let fixture = Fixture::new(None);
    let text = ClientQueryText::new("SELECT 1".into());
    let registration = fixture.post(Some(&text));
    assert_eq!(Arc::strong_count(&text.0), 1);
    assert!(fixture.service.withdraw_client_query(&registration));
    assert!(matches!(
        fixture
            .service
            .claim_client_query(&registration, fixture.at(1)),
        ClientQueryStart::Unavailable
    ));
    assert!(
        fixture
            .service
            .observe_client_query(
                "root",
                registration.id().as_str(),
                ClientQueryColumns::default(),
                fixture.at(1),
            )
            .is_none()
    );
    assert!(
        fixture
            .service
            .settle_client_query(&registration, user_canceled(), fixture.at(2))
            .is_none()
    );
    assert_eq!(Arc::strong_count(&text.0), 1);
}

#[test]
fn client_query_lifecycle_retired_registration_cannot_install_work_in_its_old_session() {
    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let lease = fixture.session(&registration);
    fixture.service.request_unstarted_client_cancel(
        &registration,
        QueryCancellationReason::ClientCancelRequested,
    );
    assert_eq!(
        fixture
            .service
            .settle_client_query(&registration, user_canceled(), fixture.at(2)),
        Some(user_canceled()),
    );
    assert!(matches!(
        fixture.begin(lease.token()),
        Err(GovernedQueryStatementBeginError::QueryControl(
            QueryControlError::StaleSession
        ))
    ));
}

mod description;
mod references;
mod statement_execution;
mod summary;

#[test]
fn management_cancel_after_claim_prevents_session_installation_and_preserves_the_actor() {
    let fixture = Fixture::new(Some(ClientQueryHistoryConfig {
        max_history: 0,
        min_expire_age: Duration::from_millis(9),
        ..Default::default()
    }));
    let registration = fixture.post(None);
    let claim = fixture.claim(&registration);
    let cancel = |user: &str, at| {
        let checked = fixture
            .service
            .authorize_query_cancellation(
                &restricted(user),
                registration.id().as_str(),
                ManagementCancellationRequest::Cancel { user: user.into() },
                fixture.at(at),
            )
            .now_or_never()
            .unwrap()?;
        fixture
            .service
            .cancel_authorized_query(checked, fixture.at(at))
    };
    assert_eq!(
        cancel("another", 2),
        Err(KillClientQueryError::PermissionDenied)
    );
    let receipt = cancel("root", 3).unwrap().unwrap();
    assert_eq!(receipt.cut(), ManagementCancellationCut::Claimed);
    assert_eq!(receipt.requester(), None);
    assert_eq!(receipt.user(), "root");
    assert!(receipt.is_user_cancel());
    assert_eq!(cancel("root", 4), Ok(None));
    assert!(matches!(
        fixture.service.register_claimed_session(
            SessionIdentity::client_statement(
                registration.id().clone(),
                crate::identity::StatementIdentity::declared("root").unwrap()
            ),
            claim
        ),
        Err(QueryControlError::ClientQueryCancelled)
    ));
    assert_eq!(
        fixture.service.settle_client_query(
            &registration,
            ClientQueryConclusion::Finished,
            fixture.at(5)
        ),
        Some(ClientQueryConclusion::ManagementCancellation(receipt))
    );
    assert_eq!(fixture.observe(&registration, 6).error, Some(USER_CANCELED));
    assert_eq!(
        cancel("another", 6),
        Err(KillClientQueryError::PermissionDenied)
    );
    assert_eq!(cancel("root", 6), Err(KillClientQueryError::NotRunning));
    fixture
        .service
        .evict_client_query_history(fixture.at(14).monotonic);
    assert_eq!(cancel("root", 15), Err(KillClientQueryError::NotFound));
}

#[test]
fn management_kill_checks_the_original_work_and_cannot_override_sealed_success() {
    let fixture = Fixture::new(Some(ClientQueryHistoryConfig::default()));
    let registration = fixture.post(None);
    let lease = fixture.session(&registration);
    let statement = fixture.begin(lease.token()).unwrap();
    let kill = |id: &ClientQueryId, user: &str, at| {
        let checked = fixture
            .service
            .authorize_query_cancellation(
                &restricted(user),
                id.as_str(),
                ManagementCancellationRequest::Kill {
                    user: user.into(),
                    message: "original message".into(),
                },
                fixture.at(at),
            )
            .now_or_never()
            .unwrap()?;
        fixture
            .service
            .cancel_authorized_query(checked, fixture.at(at))
    };
    assert_eq!(
        kill(registration.id(), "another", 2),
        Err(KillClientQueryError::PermissionDenied)
    );
    assert!(statement.cancellation().reason().is_none());
    let receipt = kill(registration.id(), "root", 3).unwrap().unwrap();
    assert_eq!(
        receipt.cut(),
        ManagementCancellationCut::Statement(statement.token())
    );
    assert_eq!(receipt.requester(), None);
    assert_eq!(receipt.user(), "root");
    assert_eq!(receipt.message(), Some("original message"));
    assert_eq!(
        statement.cancellation().reason(),
        Some(CancellationReason::Requested)
    );
    drop(statement);
    assert_eq!(
        fixture
            .service
            .settle_client_query(&registration, user_canceled(), fixture.at(4)),
        Some(ClientQueryConclusion::ManagementCancellation(receipt))
    );
    assert_eq!(
        fixture.observe(&registration, 5).error,
        Some(ADMINISTRATIVELY_KILLED)
    );

    let second = fixture.post(None);
    let second_lease = fixture.session(&second);
    let second_work = fixture.begin(second_lease.token()).unwrap();
    assert_eq!(
        kill(registration.id(), "root", 6),
        Err(KillClientQueryError::NotRunning)
    );
    assert_eq!(
        fixture
            .control
            .seal_governed_statement_visibility(second_work.token()),
        GovernedStatementVisibilitySealOutcome::Sealed
    );
    assert_eq!(kill(second.id(), "root", 7), Ok(None));
    assert!(second_work.cancellation().reason().is_none());
    assert_eq!(
        fixture.service.settle_client_query(
            &second,
            ClientQueryConclusion::Finished,
            fixture.at(8)
        ),
        Some(ClientQueryConclusion::Finished)
    );
    assert_eq!(
        kill(second.id(), "root", 9),
        Err(KillClientQueryError::NotRunning)
    );
    assert_eq!(
        fixture.observe(&second, 10).state,
        ClientQueryState::Finished
    );
}

/// The registration must hold the winning protocol cause before the
/// admission future is polled again, even if the next request disagrees.
#[tokio::test]
async fn queued_protocol_interrupt_records_the_original_cause_before_withdrawal() {
    let fixture = Fixture::with_workload(
        None,
        AdmissionConfig {
            query_concurrency_limit: 1,
            ..AdmissionConfig::default()
        },
    );
    let first = fixture.post(None);
    let holder = fixture.session(&first);
    let admission = fixture.workload.clone();
    let mut running = fixture
        .service
        .begin_queued_governed_query_statement(holder.token(), &admission, None, None, None)
        .await
        .unwrap();
    for (cause, later, expected, fallback) in [
        (
            CancellationReason::ClientDisconnected,
            CancellationReason::ClientCancelRequested,
            ABANDONED_QUERY,
            USER_CANCELED,
        ),
        (
            CancellationReason::ClientCancelRequested,
            CancellationReason::ClientDisconnected,
            USER_CANCELED,
            ABANDONED_QUERY,
        ),
    ] {
        let target = fixture.post(None);
        let session = fixture.session(&target);
        let mut waiting = Box::pin(fixture.service.begin_queued_governed_query_statement(
            session.token(),
            &admission,
            None,
            None,
            None,
        ));
        assert!(futures::poll!(&mut waiting).is_pending());
        fixture
            .service
            .interrupt_client_statement(&target, cause.clone());
        fixture.service.interrupt_client_statement(&target, later);
        assert!(matches!(
            fixture.service.client_query_cancellation(&target),
            Some(ClientQueryCancellation::Protocol(reason))
                if protocol_cancellation_error(&reason) == Some(expected)
        ));
        assert!(matches!(
            waiting.await,
            Err(GovernedQueryStatementBeginError::Admission(StatementError::Cancelled(actual)))
                if actual == cause
        ));
        assert_eq!(
            fixture.service.settle_client_query(
                &target,
                ClientQueryConclusion::Failed(fallback),
                fixture.at(3),
            ),
            Some(ClientQueryConclusion::Failed(expected))
        );
        assert_eq!(fixture.workload.admission.snapshot().queued_queries, 0);
    }
    assert!(running.cancellation().reason().is_none());
    drop(running.take_execution_owner().unwrap());
    assert_eq!(
        running.finish(),
        crate::session_control::GovernedStatementFinishOutcome::Completed
    );
    assert_eq!(
        fixture
            .service
            .settle_client_query(&first, ClientQueryConclusion::Finished, fixture.at(4),),
        Some(ClientQueryConclusion::Finished)
    );
}

#[tokio::test]
async fn management_cancel_withdraws_only_the_target_waiting_for_admission() {
    let fixture = Fixture::with_workload(
        None,
        AdmissionConfig {
            query_concurrency_limit: 1,
            ..AdmissionConfig::default()
        },
    );
    let first = fixture.post(None);
    let first_session = fixture.session(&first);
    let second = fixture.post(None);
    let second_session = fixture.session(&second);
    let admission = fixture.workload.clone();
    let mut running = fixture
        .service
        .begin_queued_governed_query_statement(first_session.token(), &admission, None, None, None)
        .await
        .unwrap();
    let mut waiting = Box::pin(fixture.service.begin_queued_governed_query_statement(
        second_session.token(),
        &admission,
        None,
        None,
        None,
    ));
    assert!(futures::poll!(&mut waiting).is_pending());
    let receipt = fixture
        .service
        .request_query_cancellation(
            second.id().as_str(),
            ManagementCancellationRequest::Cancel {
                user: "root".into(),
            },
            fixture.at(2),
        )
        .unwrap()
        .unwrap();
    assert!(
        matches!(receipt.cut(), ManagementCancellationCut::Statement(token) if token.session() == second_session.token())
    );
    assert!(matches!(
        waiting.await,
        Err(GovernedQueryStatementBeginError::Admission(
            StatementError::Cancelled(CancellationReason::ClientCancelRequested)
        ))
    ));
    assert_eq!(
        fixture
            .service
            .settle_client_query(&second, user_canceled(), fixture.at(3)),
        Some(ClientQueryConclusion::ManagementCancellation(receipt))
    );
    let abandoned = fixture.post(None);
    let session = fixture.session(&abandoned);
    let mut waiting = Box::pin(fixture.service.begin_queued_governed_query_statement(
        session.token(),
        &admission,
        None,
        None,
        None,
    ));
    assert!(futures::poll!(&mut waiting).is_pending());
    assert_eq!(
        fixture
            .service
            .cancel_session_statement(session.token(), QueryCancellationReason::ClientDisconnected),
        QueryCancelOutcome::Requested
    );
    assert!(matches!(
        waiting.await,
        Err(GovernedQueryStatementBeginError::Admission(
            StatementError::Cancelled(CancellationReason::ClientDisconnected)
        ))
    ));
    assert_eq!(
        fixture
            .service
            .settle_client_query(&abandoned, user_canceled(), fixture.at(3)),
        Some(ClientQueryConclusion::Failed(ABANDONED_QUERY))
    );
    assert!(running.cancellation().reason().is_none());
    drop(running.take_execution_owner().unwrap());
    assert_eq!(
        running.finish(),
        crate::session_control::GovernedStatementFinishOutcome::Completed
    );
    assert_eq!(
        fixture
            .service
            .settle_client_query(&first, ClientQueryConclusion::Finished, fixture.at(4)),
        Some(ClientQueryConclusion::Finished)
    );
}

#[tokio::test]
async fn session_preparation_without_submission_keeps_group_out_of_live_and_final_observations() {
    let fixture = Fixture::new(Some(ClientQueryHistoryConfig::default()));
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let owner = fixture
        .service
        .begin_governed_query_session_preparation(
            session.token(),
            &fixture.workload,
            Arc::from("WITH SESSION required_workers_count = NULL SELECT 1"),
            novarocks_query_results::ResultWindowClass::Client,
            novarocks_query_admission::ResourceGroup::Default,
        )
        .unwrap();
    let assert_unsubmitted = |row: ClientQueryObservation| {
        assert_eq!(row.queued, Duration::ZERO);
        let admission = row.admission.expect("registered statement");
        assert!(admission.group().is_none());
        assert!(admission.queued_at().is_none());
        assert!(admission.granted_at().is_none());
        assert!(admission.rejection().is_none());
        assert!(admission.released_at().is_none());
        assert_eq!(row.resource_group_wait, Duration::ZERO);
    };
    assert_unsubmitted(fixture.observe(&registration, 2));
    drop(owner);
    drop(session);
    assert_eq!(
        fixture
            .service
            .settle_client_query(&registration, user_canceled(), fixture.at(3)),
        Some(user_canceled())
    );
    assert_unsubmitted(fixture.observe(&registration, 4));
}

#[tokio::test]
async fn client_query_lifecycle_returns_one_running_place_after_original_history_handoff() {
    let fixture = Fixture::with_workload(
        Some(ClientQueryHistoryConfig::default()),
        AdmissionConfig {
            query_concurrency_limit: 1,
            waiting_limit: 1,
        },
    );
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let admission = fixture.workload.clone();
    let owner = fixture
        .service
        .begin_queued_governed_query_statement(session.token(), &admission, None, None, None)
        .await
        .unwrap();
    let waiting = fixture.post(None);
    let second = fixture.session(&waiting);
    let next = fixture.service.begin_queued_governed_query_statement(
        second.token(),
        &admission,
        None,
        None,
        None,
    );
    tokio::pin!(next);
    assert!(futures::poll!(&mut next).is_pending());
    assert_eq!(fixture.workload.admission.snapshot().queued_queries, 1);

    let group = &["global"];
    let queued = fixture.observe(&waiting, 2);
    let facts = queued.admission.as_ref().unwrap();
    assert_eq!(facts.group().unwrap().segments(), group);
    assert!(facts.queued_at().is_some());
    assert!(facts.dequeued_at().is_none());
    assert!(
        fixture
            .observe(&registration, 2)
            .admission
            .unwrap()
            .granted_at()
            .is_some()
    );
    let refused = fixture.post(None);
    let third = fixture.session(&refused);
    let outcome = fixture
        .service
        .begin_queued_governed_query_statement(third.token(), &admission, None, None, None)
        .await;
    assert!(matches!(
        outcome,
        Err(
            crate::session_control::GovernedQueryStatementBeginError::Admission(
                crate::statement_error::StatementError::Admission(
                    novarocks_query_admission::AdmissionError::QueryQueueFull(
                        novarocks_query_admission::QueueLimit::Default
                    )
                )
            )
        )
    ));
    let refusal = fixture.observe(&refused, 2);
    assert_eq!(
        refusal.admission.unwrap().group().unwrap().segments(),
        group
    );
    assert_eq!(refusal.resource_group_wait, Duration::ZERO);
    assert_eq!(fixture.workload.admission.snapshot().queued_queries, 1);
    drop(third);
    let rejected = fixture.control.client_business().rejected;
    let full = ClientQueryConclusion::Failed(ClientQueryFailure {
        code: 131074,
        name: "QUERY_QUEUE_FULL",
        error_type: "INSUFFICIENT_RESOURCES",
    });
    for proposal in [full.clone(), ClientQueryConclusion::Finished] {
        assert_eq!(
            fixture
                .service
                .settle_client_query(&refused, proposal, fixture.at(3)),
            Some(full.clone())
        );
        assert_eq!(fixture.control.client_business().rejected, rejected + 1);
    }

    // A driver failure can return its session before the HTTP registry has
    // recorded the conclusion. This is still the original live statement.
    drop(owner);
    drop(session);
    assert_eq!(fixture.workload.admission.snapshot().admitted_queries, 1);
    assert!(futures::poll!(&mut next).is_pending());
    assert_eq!(
        fixture
            .service
            .settle_client_query(&registration, user_canceled(), fixture.at(3)),
        Some(user_canceled())
    );
    let pending = fixture.observe(&waiting, 3);
    assert_eq!(pending.state, ClientQueryState::Queued);
    let unclaimed = pending.admission.unwrap();
    assert!(unclaimed.granted_at().is_some());
    assert!(unclaimed.claimed_at().is_none());
    assert_eq!(fixture.workload.admission.snapshot().queued_queries, 0);
    let next = tokio::time::timeout(Duration::from_secs(1), next)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(queued.state, ClientQueryState::Queued);
    assert!(facts.dequeued_at().is_none());
    assert!(facts.granted_at().is_none());
    let granted = fixture.observe(&waiting, 4000);
    assert_eq!(granted.state, ClientQueryState::WaitingForResources);
    next.decision().begin_execution();
    assert_eq!(
        fixture.observe(&waiting, 4000).state,
        ClientQueryState::Running
    );
    let facts = granted.admission.unwrap();
    assert_eq!(facts.dequeued_at(), facts.granted_at());
    let duration = facts
        .dequeued_at()
        .unwrap()
        .duration_since(facts.queued_at().unwrap());
    assert_eq!(
        fixture.observe(&waiting, 4000).resource_group_wait,
        duration
    );
    assert_eq!(fixture.observe(&registration, 4).error, Some(USER_CANCELED));
    assert_eq!(
        fixture.service.settle_client_query(
            &registration,
            ClientQueryConclusion::Finished,
            fixture.at(5)
        ),
        Some(user_canceled())
    );
    assert_eq!(fixture.workload.admission.snapshot().admitted_queries, 1);
    drop(next);
    assert_eq!(
        fixture
            .service
            .settle_client_query(&waiting, user_canceled(), fixture.at(6)),
        Some(user_canceled())
    );
    let historical = fixture.observe(&waiting, 9000);
    assert_eq!(historical.resource_group_wait, duration);
    assert_eq!(historical.queued, granted.queued);
    assert!(
        historical
            .admission
            .as_ref()
            .unwrap()
            .released_at()
            .is_some()
    );
    assert_eq!(
        historical.admission.unwrap().group().unwrap().segments(),
        group
    );
    assert_eq!(fixture.workload.admission.snapshot().admitted_queries, 0);
}

#[test]
fn public_failure_text_follows_the_original_history_and_last_reader() {
    let fixture = Fixture::new(Some(ClientQueryHistoryConfig {
        max_history: 0,
        min_expire_age: Duration::from_millis(5),
        ..Default::default()
    }));
    let registration = fixture.post(None);
    fixture
        .service
        .settle_client_query(&registration, user_canceled(), fixture.at(1))
        .unwrap();
    registration.retain_public_failure(ABANDONED_QUERY, "wrong conclusion");
    registration.retain_public_failure(USER_CANCELED, "original public message");
    registration.retain_public_failure(USER_CANCELED, "later replay");
    let status = || {
        fixture
            .service
            .client_query_history_status()
            .unwrap()
            .failure_messages
    };
    assert_eq!(status().backings, 1);
    let read = |pruned| {
        let ClientQueryDetailLookup::Found(row) = fixture.service.observe_client_query_detail(
            "root",
            registration.id().as_str(),
            pruned,
            fixture.at(2),
        ) else {
            panic!("expected query history")
        };
        assert_eq!(row.observation.error, Some(USER_CANCELED));
        row.failure_message
    };
    assert!(read(true).is_none());
    let alias = read(false).unwrap();
    assert_eq!(alias.as_str(), "original public message");
    assert_eq!(status().requested_bytes, alias.retained_bytes().unwrap());
    fixture
        .service
        .evict_client_query_history(fixture.at(6).monotonic);
    assert_eq!(status().backings, 1);
    drop(alias);
    registration.retain_public_failure(USER_CANCELED, "already expired");
    assert_eq!(status().requested_bytes, 0);
}

/// A protocol observer cannot see a lock that is held while its waker
/// runs. Inspect the registry directly to detect re-entry without deadlock.
#[tokio::test(start_paused = true)]
async fn cancellation_wakes_only_after_the_management_receipt_is_complete() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Wake, Waker};

    struct Inspect {
        owner: Arc<QueryApplicationControl>,
        registration: ClientQueryRegistration,
        seen: AtomicBool,
    }
    impl Wake for Inspect {
        fn wake(self: Arc<Self>) {
            let _unlocked = self
                .owner
                .state
                .try_lock()
                .expect("registry unlocked before wake");
            assert!(matches!(
                self.registration.0.cancellation.get(),
                Some(ClientQueryCancellation::Management(_))
            ));
            self.seen.store(true, Ordering::Release);
        }
    }
    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let lease = fixture.session(&registration);
    let statement = fixture.begin(lease.token()).unwrap();
    let inspect = Arc::new(Inspect {
        owner: fixture.control.clone(),
        registration: registration.clone(),
        seen: AtomicBool::new(false),
    });
    let waker = Waker::from(inspect.clone());
    let mut cx = Context::from_waker(&waker);
    let mut work = std::pin::pin!(statement.cancellation().cancelled());
    let mut client = std::pin::pin!(registration.cancellation_requested());
    assert!(work.as_mut().poll(&mut cx).is_pending());
    assert!(client.as_mut().poll(&mut cx).is_pending());
    assert!(
        fixture
            .service
            .request_query_cancellation(
                registration.id().as_str(),
                ManagementCancellationRequest::Cancel {
                    user: "root".into()
                },
                fixture.at(3),
            )
            .unwrap()
            .is_some()
    );
    assert!(inspect.seen.load(Ordering::Acquire));
    assert!(work.as_mut().poll(&mut cx).is_ready());
    assert!(client.as_mut().poll(&mut cx).is_ready());
}

#[tokio::test]
async fn filtered_query_page_keeps_the_scanned_cursor_and_skips_the_policy_for_own_rows() {
    let fixture = Fixture::new(Some(ClientQueryHistoryConfig::default()));
    let service = &fixture.service;
    let mut ids = [
        service.mint_client_query_id(),
        service.mint_client_query_id(),
        service.mint_client_query_id(),
    ];
    ids.sort();
    let register = |index: usize, user: &str| {
        service
            .register_client_query(
                ids[index].clone(),
                crate::identity::StatementIdentity::declared(user).unwrap(),
                Default::default(),
                None,
                fixture.created,
            )
            .unwrap()
    };
    let historical = register(0, "root");
    let active = register(1, "root");
    let own = register(2, "alice");
    service.settle_client_query(&historical, ClientQueryConclusion::Finished, fixture.at(1));
    let policy = Arc::new(TestPolicy::default());
    policy.hide_query_owner("root");
    let caller = access("alice", policy.clone());
    let columns = ClientQueryColumns::default();
    let ids = ids
        .iter()
        .map(|id| id.as_str().to_owned())
        .collect::<std::collections::BTreeSet<_>>();
    for points in [None, Some(&ids)] {
        let before = policy.calls().len();
        let (rows, cursor) = service
            .visible_client_queries(&caller, points, None, 2, columns, fixture.at(2))
            .await
            .unwrap();
        assert!(rows.is_empty());
        assert_eq!(cursor.as_deref(), Some(active.id().as_str()));
        let (rows, next) = service
            .visible_client_queries(
                &caller,
                points,
                cursor.as_deref(),
                2,
                columns,
                fixture.at(2),
            )
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].query_id.as_str(), own.id().as_str());
        assert!(next.is_none());
        assert_eq!(policy.calls().len(), before + 1);
        assert_eq!(
            policy.calls()[before].1,
            Call::Owners(["root".to_owned()].into())
        );
    }
}

#[tokio::test]
async fn an_authorized_kill_cannot_move_to_a_new_registration_for_the_same_id() {
    let fixture = Fixture::new(None);
    let original = fixture.post(None);
    let service = &fixture.service;
    let operator = unrestricted("operator");
    let checked = service
        .authorize_query_cancellation(
            &operator,
            original.id().as_str(),
            ManagementCancellationRequest::Cancel {
                user: "operator".into(),
            },
            fixture.at(1),
        )
        .await
        .unwrap();
    assert!(service.withdraw_client_query(&original));
    let replacement = service
        .register_client_query(
            original.id().clone(),
            crate::identity::StatementIdentity::declared("root").unwrap(),
            Default::default(),
            None,
            fixture.at(2),
        )
        .unwrap();
    assert_eq!(
        service.cancel_authorized_query(checked, fixture.at(3)),
        Err(KillClientQueryError::NotFound)
    );
    assert!(service.client_query_cancellation(&replacement).is_none());
}

/// White-box because history keeps every rule, while a detail never lists more
/// than the configured number.
#[test]
fn details_list_the_slowest_rules_and_history_keeps_all_of_them() {
    use crate::completed_plan_fixture::plan_observed;
    use crate::optimizer_rules::OptimizerRuleSummary;
    use std::collections::BTreeMap;

    for conclusion in [
        ClientQueryConclusion::Finished,
        ClientQueryConclusion::Failed(USER_CANCELED),
    ] {
        let fixture = Fixture::new(Some(ClientQueryHistoryConfig {
            reported_rule_stats_limit: 2,
            ..Default::default()
        }));
        let registration = fixture.post(None);
        let session = fixture.session(&registration);
        let statement = fixture.begin(session.token()).unwrap();
        let report = statement
            .query_cancellation()
            .rule_statistics_observer()
            .unwrap();
        let rules = |pruned| {
            let ClientQueryDetailLookup::Found(detail) =
                fixture.service.observe_client_query_detail(
                    "root",
                    registration.id().as_str(),
                    pruned,
                    fixture.at(5),
                )
            else {
                panic!("the query is visible");
            };
            detail.optimizer_rules
        };
        assert_eq!(rules(false), []);

        let merged = Arc::new(std::sync::Mutex::new(BTreeMap::<
            String,
            OptimizerRuleSummary,
        >::new()));
        let plan = |sql| {
            let (merged, report) = (Arc::clone(&merged), Arc::clone(&report));
            plan_observed(
                sql,
                Arc::new(move |statistics| {
                    report(statistics);
                    let mut merged = merged.lock().unwrap();
                    for (name, record) in statistics.iter() {
                        let rule = merged.entry(name.into()).or_insert(OptimizerRuleSummary {
                            rule: name.into(),
                            invocations: 0,
                            applied: 0,
                            total_nanos: 0,
                            failures: 0,
                        });
                        rule.invocations += record.checks;
                        rule.applied += record.applied;
                        rule.total_nanos += record.check_nanos;
                        rule.failures += record.failures;
                    }
                }),
            );
        };
        plan("SELECT 1 AS a");
        let first = merged.lock().unwrap()["CostBasedSearch"].invocations;
        plan("SELECT a FROM (VALUES 1, 2) AS t(a) ORDER BY a LIMIT 1");
        let mut expected: Vec<_> = merged.lock().unwrap().values().cloned().collect();
        expected.sort_by(|left, right| {
            (right.total_nanos.cmp(&left.total_nanos)).then(left.rule.cmp(&right.rule))
        });
        assert!(expected.len() > 2);
        assert!(merged.lock().unwrap()["CostBasedSearch"].invocations > first);
        assert_eq!(rules(false), expected[..2]);
        assert_eq!(rules(true), []);

        let settled = fixture
            .service
            .settle_client_query(&registration, conclusion, fixture.at(4));
        assert!(settled.is_some());
        // A planning thread that outlives the statement still reports.
        plan_observed("SELECT 1 AS a", Arc::clone(&report));
        assert_eq!(rules(false), expected[..2]);
        assert_eq!(rules(true), []);
        let state = fixture.control.lock();
        let row = state
            .client_queries
            .history
            .get_live(registration.id().as_str(), fixture.at(5).monotonic)
            .unwrap();
        let kept = row.detail(
            fixture.control.process,
            ClientQueryColumns::default(),
            fixture.at(5),
            false,
            usize::MAX,
        );
        assert_eq!(kept.optimizer_rules, expected);
    }
}

#[test]
fn first_claim_counts_before_session_and_only_until_settlement() {
    let fixture = Fixture::new(None);
    let a = fixture.post(None);
    let b = fixture.post(None);
    let mut changed = fixture.control.subscribe_client_business();
    assert_eq!(fixture.control.claimed_client_queries(), 0);
    let _claim = fixture.claim(&a);
    assert!(changed.has_changed().unwrap());
    changed.borrow_and_update();
    fixture.control.close_client_claims();
    assert!(changed.has_changed().unwrap());
    changed.borrow_and_update();
    assert!(matches!(
        fixture.service.claim_client_query(&b, fixture.at(2)),
        ClientQueryStart::Draining
    ));
    assert_eq!(fixture.control.claimed_client_queries(), 1);
    fixture
        .service
        .settle_client_query(&a, ClientQueryConclusion::Finished, fixture.at(3))
        .unwrap();
    assert!(changed.has_changed().unwrap());
    assert_eq!(fixture.control.claimed_client_queries(), 0);
}

mod admission;
