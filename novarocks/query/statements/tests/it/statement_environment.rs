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
use novarocks_cluster_types::ClusterRole;
use novarocks_query::{
    admitted_query_context::{RequestAdmission, RequestContext, StatementAdmissionContext},
    api::WorkerTopologySnapshot,
    cancellation::{QueryCancellationReason, QueryCancellationSource},
    statement_workers::testkit::statement_workers,
};
use novarocks_scalar_types::{StatementStartUtc, StatementTimeEnvironment, TimeZoneKey};
use novarocks_sql::{
    compiler::{SessionOptimizerSettings, SqlFoldDependencyObserver},
    sql_mode::{SqlSemanticSettings, StatementSessionEnvironment},
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::{Duration, Instant};

#[test]
fn statement_environment_survives_initial_admission_and_later_topology_rounds() {
    let environment = StatementTimeEnvironment {
        locale: novarocks_scalar_types::TemporalLocale::Chinese,
        start: StatementStartUtc::try_new(-1, 987_654_321).unwrap(),
        zone: TimeZoneKey::parse("Europe/Warsaw").unwrap(),
    };
    let cancellation = QueryCancellationSource::new();
    let deadline = Some(Instant::now() + Duration::from_secs(30));
    let caller = StatementSessionEnvironment::new(
        novarocks_connector_types::ConnectorIdentity::new(
            "alice",
            vec!["admin".into(), "engineer".into()],
        )
        .unwrap(),
        Some("iceberg".into()),
        None,
    );
    let settings = SqlSemanticSettings::default()
        .with_statement_time(environment)
        .with_statement_session(Some(caller.clone()));
    let workers = statement_workers(0);
    let initial = RequestContext::admit(RequestAdmission::new(
        None,
        "db".into(),
        ClusterRole::Coordinator,
        WorkerTopologySnapshot::empty(7),
        Arc::clone(&workers),
        deadline,
        cancellation.view(),
        SessionOptimizerSettings::default(),
        settings,
        None,
    ));
    let statement = StatementAdmissionContext::new(
        None,
        initial.session().current_database().to_owned(),
        initial.execution().role(),
        Arc::clone(&workers),
        initial.execution().deadline(),
        initial.execution().cancellation().clone(),
        initial.execution().optimizer_settings().clone(),
        initial.session().sql_semantics().clone(),
        None,
    );
    let round = statement.for_topology(WorkerTopologySnapshot::empty(8));
    let derived_round = statement
        .clone()
        .for_topology(WorkerTopologySnapshot::empty(9));
    cancellation.request(QueryCancellationReason::ClientDisconnected);
    for (context, revision) in [(initial, 7), (round, 8), (derived_round, 9)] {
        assert_eq!(
            context.connector_identity(),
            Some(caller.connector_identity())
        );
        assert_eq!(
            context.execution().connector_identity(),
            context.connector_identity()
        );
        assert_eq!(context.execution().topology().revision(), revision);
        assert!(Arc::ptr_eq(
            context.execution().workers().unwrap(),
            &workers
        ));
        assert!(Arc::ptr_eq(
            context.execution().clone().workers().unwrap(),
            &workers
        ));
        assert_eq!(context.execution().deadline(), deadline);
        assert!(context.execution().cancellation().is_cancelled());
        assert_eq!(
            context.session().sql_semantics().statement_time(),
            Some(environment)
        );
        assert_eq!(
            context.execution().sql_semantics().statement_time(),
            Some(environment)
        );
        assert_eq!(
            context.session().sql_semantics().statement_session(),
            Some(&caller)
        );
        assert_eq!(
            context.execution().sql_semantics().statement_session(),
            Some(&caller)
        );
    }
}

#[test]
fn operation_identity_keeps_only_effective_user_and_canonical_groups() {
    use novarocks_connector_types::{ConnectorIdentity, OperationIdentity};
    use novarocks_query::identity::{AuthenticationMethod, StatementIdentity};
    let statement = StatementIdentity {
        principal: "alice@example.org".into(),
        mapped_user: "alice".into(),
        original_user: "alice".into(),
        method: AuthenticationMethod::Password,
        secure: true,
        effective: ConnectorIdentity::new("alice", vec!["b".into(), "a".into(), "b".into()])
            .unwrap(),
    };
    assert!(statement.credentials_verified());
    assert_eq!(statement.user().as_ref(), "alice");
    assert_eq!(statement.groups(), ["a", "b"]);
    let empty = ConnectorIdentity::new("alice", vec![]).unwrap();
    assert_ne!(
        OperationIdentity::Statement(empty),
        OperationIdentity::Background
    );
    assert!(ConnectorIdentity::new("", vec![]).is_err());
}

struct Observer(Arc<AtomicUsize>);
impl Drop for Observer {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}
impl SqlFoldDependencyObserver for Observer {}
fn observer() -> (Arc<dyn SqlFoldDependencyObserver>, Arc<AtomicUsize>) {
    let drops = Arc::new(AtomicUsize::new(0));
    (Arc::new(Observer(Arc::clone(&drops))), drops)
}
fn statement() -> StatementAdmissionContext {
    StatementAdmissionContext::new(
        Some("fixture_catalog".into()),
        "fixture_database".into(),
        ClusterRole::Coordinator,
        statement_workers(0),
        None,
        QueryCancellationSource::new().view(),
        SessionOptimizerSettings::default(),
        novarocks_sql::sql_mode::SqlSemanticSettings::default(),
        Some(novarocks_result_types::ClientPresentationFamily::TrinoJson(
            novarocks_result_types::TrinoJsonFacts {
                parametric_datetime: true,
                parametric_interval: false,
                variant: true,
                variant_binary: true,
                number: false,
            },
        )),
    )
}

#[test]
fn sql_dependency_context_default_admission_and_round_have_no_observer() {
    let statement = statement();
    assert!(statement.fold_dependency_observer().is_none());
    assert!(
        statement
            .for_topology(WorkerTopologySnapshot::empty(1))
            .execution()
            .fold_dependency_observer()
            .is_none()
    );
    let request = RequestContext::admit(RequestAdmission::new(
        None,
        "fixture".into(),
        ClusterRole::Coordinator,
        WorkerTopologySnapshot::empty(2),
        statement_workers(0),
        None,
        QueryCancellationSource::new().view(),
        SessionOptimizerSettings::default(),
        novarocks_sql::sql_mode::SqlSemanticSettings::default(),
        Some(novarocks_result_types::ClientPresentationFamily::TrinoJson(
            novarocks_result_types::TrinoJsonFacts {
                parametric_datetime: true,
                parametric_interval: false,
                variant: true,
                variant_binary: true,
                number: false,
            },
        )),
    ));
    assert!(request.execution().fold_dependency_observer().is_none());
}

#[test]
fn sql_dependency_context_rounds_and_clone_retain_the_same_owner_until_last_drop() {
    let (observer, drops) = observer();
    let statement = statement().with_fold_dependency_observer(Arc::clone(&observer));
    let first = statement.for_topology(WorkerTopologySnapshot::empty(1));
    let second = statement.for_topology(WorkerTopologySnapshot::empty(2));
    let clone = first.clone();
    for request in [&first, &second, &clone] {
        assert!(Arc::ptr_eq(
            request.execution().fold_dependency_observer().unwrap(),
            &observer
        ));
    }
    assert_eq!(first.execution().topology().revision(), 1);
    assert_eq!(second.execution().topology().revision(), 2);
    drop(observer);
    drop(statement);
    drop(first);
    drop(second);
    assert_eq!(drops.load(Ordering::Relaxed), 0);
    drop(clone);
    assert_eq!(drops.load(Ordering::Relaxed), 1);
}

#[test]
fn sql_dependency_context_distinct_statements_never_share_an_implicit_observer() {
    let (a, drops_a) = observer();
    let (b, drops_b) = observer();
    let first = statement().with_fold_dependency_observer(a);
    let second = statement().with_fold_dependency_observer(b);
    assert!(!Arc::ptr_eq(
        first.fold_dependency_observer().unwrap(),
        second.fold_dependency_observer().unwrap()
    ));
    drop(first);
    assert_eq!(drops_a.load(Ordering::Relaxed), 1);
    assert_eq!(drops_b.load(Ordering::Relaxed), 0);
    drop(second);
    assert_eq!(drops_b.load(Ordering::Relaxed), 1);
}

#[test]
fn sql_dependency_context_request_attachment_keeps_original_session_and_control_facts() {
    let statement = statement();
    let request = statement.for_topology(WorkerTopologySnapshot::empty(3));
    let (observer, _) = observer();
    let request = request.with_fold_dependency_observer(Arc::clone(&observer));
    assert_eq!(request.session().current_catalog(), Some("fixture_catalog"));
    assert_eq!(request.session().current_database(), "fixture_database");
    assert_eq!(request.execution().role(), ClusterRole::Coordinator);
    assert_eq!(request.execution().deadline(), statement.deadline());
    assert!(Arc::ptr_eq(
        request
            .preparation()
            .execution()
            .fold_dependency_observer()
            .unwrap(),
        &observer
    ));
    assert!(statement.fold_dependency_observer().is_none());
}

#[test]
fn sql_dependency_context_retry_projection_borrows_the_original_observer_explicitly() {
    let (observer, _) = observer();
    let request = statement()
        .for_topology(WorkerTopologySnapshot::empty(4))
        .with_fold_dependency_observer(Arc::clone(&observer));
    let retry = statement()
        .with_optional_fold_dependency_observer(
            request.execution().fold_dependency_observer().cloned(),
        )
        .for_topology(WorkerTopologySnapshot::empty(5));
    assert!(Arc::ptr_eq(
        retry.execution().fold_dependency_observer().unwrap(),
        &observer
    ));
    let absent = statement()
        .with_optional_fold_dependency_observer(None)
        .for_topology(WorkerTopologySnapshot::empty(6));
    assert!(absent.execution().fold_dependency_observer().is_none());
}
