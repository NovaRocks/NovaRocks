// SPDX-License-Identifier: Apache-2.0

use super::*;
use novarocks_access_control::{
    AccessError, AccessSubject, CatalogAction, StatementAccess, TableName,
};
use novarocks_access_control_testkit::{Call, TestPolicy};
use novarocks_query::query_control::{
    ClientQueryConclusion, ClientQueryRegistration, ClientQueryStart, ClientQueryTime,
};
use novarocks_query_admission::AdmissionConfig;

mod authorization;
mod operation_access;
mod planning_limit;
mod selection;

fn policy() -> (Arc<TestPolicy>, StatementAccess) {
    let policy = Arc::new(TestPolicy::default());
    let access = StatementAccess {
        subject: AccessSubject::new("alice", vec!["writers".into()]).unwrap(),
        policy: policy.clone(),
    };
    (policy, access)
}

pub(in crate::query) fn request(
    service: &CoordinatorQueryService,
    host: &novarocks_catalog::ConnectorControlHost,
) -> StatementSessionRequest {
    StatementSessionRequest::new(
        service.query_control().mint_client_query_id(),
        novarocks_query::identity::StatementIdentity::declared("alice").unwrap(),
        novarocks_query::session_value::SessionValue::try_new(
            None,
            None,
            vec![],
            None,
            novarocks_result_types::ClientPresentationFamily::TrinoJson(
                novarocks_result_types::TrinoJsonFacts::default(),
            ),
        )
        .unwrap(),
        host.access_control(),
    )
}

pub(in crate::query) async fn execute(
    session: &Arc<CoordinatorQuerySession>,
    sql: &str,
) -> Result<(), QueryServiceError> {
    let (output, terminal) = session.execute_statement(sql).await?.into_parts();
    let result = match output {
        StatementResult::GovernedCompletion(result) => {
            let (_, mut owner) = result.into_parts();
            let _ = owner.seal_success_visibility();
            let _ = owner.complete();
            Ok(())
        }
        StatementResult::GovernedQuery(result) => {
            let (_, mut owner) = result.into_parts();
            let _ = owner.seal_success_visibility();
            let _ = owner.complete();
            Ok(())
        }
        StatementResult::GovernedError(result) => {
            let (error, mut owner) = result.into_parts();
            let _ = owner.fail();
            Err(error)
        }
        _ => panic!("expected a governed command for {sql}"),
    };
    terminal.complete();
    result
}

fn control(policy: Arc<TestPolicy>) -> Arc<novarocks_catalog::ConnectorControlHost> {
    Arc::new(
        novarocks_catalog::ConnectorControlHost::new()
            .with_system_policies(vec![policy])
            .unwrap(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invisible_use_keeps_the_original_catalog_and_schema() {
    use novarocks_query::sql::{
        catalog::SessionCatalogPort,
        session::registry::{SessionCatalogPropertyAdmission, SessionCatalogPropertyPort},
    };
    struct Catalog;
    impl SessionCatalogPropertyPort for Catalog {
        fn session_property_catalog(
            &self,
            _: &str,
        ) -> Result<SessionCatalogPropertyAdmission, QueryServiceError> {
            unreachable!()
        }
    }
    #[async_trait::async_trait]
    impl SessionCatalogPort for Catalog {
        fn database_exists(&self, name: &str) -> Result<bool, QueryServiceError> {
            Ok(matches!(name, "hidden" | "allowed"))
        }
        fn require_external_catalog_ready(&self, catalog: &str) -> Result<(), QueryServiceError> {
            assert_eq!(catalog, "invisible");
            Ok(())
        }
        async fn external_namespace_exists(
            &self,
            _: novarocks_connector_api::connector::ConnectorRequestContext,
            _: &novarocks_query::admitted_query_context::QueryResultCapacityBinding,
            _: &str,
            _: &str,
        ) -> Result<bool, QueryServiceError> {
            panic!("invisible catalog must short-circuit schema lookup")
        }
    }
    let (policy, _) = policy();
    policy.hide_catalog("invisible");
    policy.hide_schema("default_catalog", "hidden");
    let host = control(policy);
    crate::server::with_statement_service_and_control(
        AdmissionConfig {
            query_concurrency_limit: 1,
            waiting_limit: 1,
        },
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        host.clone(),
        async |mut service, workload, _| {
            service.set_test_catalogs(Arc::new(Catalog));
            let session = service
                .open_coordinator_statement_session(request(&service, &host))
                .unwrap();
            let initial = || {
                let state = session.session_state();
                (
                    state.explicit_catalog().map(str::to_owned),
                    state.explicit_database().map(str::to_owned),
                )
            };
            let before = initial();
            for sql in ["USE invisible.allowed", "USE default_catalog.hidden"] {
                let error = execute(&session, sql).await.unwrap_err();
                assert_eq!(
                    error.kind(),
                    QueryServiceErrorKind::PermissionDenied,
                    "{sql}: {error:?}"
                );
                assert_eq!(initial(), before);
            }
            execute(&session, "USE default_catalog.allowed")
                .await
                .unwrap();
            assert_eq!(
                initial(),
                (Some("default_catalog".into()), Some("allowed".into()))
            );
            session.close();
            workload.wait_until_idle().await;
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exclude_columns_checks_retained_columns_even_under_constant_projection() {
    let (policy, _) = policy();
    let host = control(policy.clone());
    crate::server::with_statement_service_and_control(
        AdmissionConfig {
            query_concurrency_limit: 1,
            waiting_limit: 1,
        },
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        host.clone(),
        async |service, workload, _| {
            let run = async |sql: &str| {
                let session = service
                    .open_coordinator_statement_session(request(&service, &host))
                    .unwrap();
                let result = execute(&session, sql).await;
                session.close();
                workload.wait_until_idle().await;
                result
            };
            run("CREATE VIEW src AS SELECT 1 AS secret, 2 AS visible").await.unwrap();
            policy.decide(|_, call| match call {
                Call::Catalog(_, CatalogAction::SelectFromColumns { table, columns, .. })
                    if table.table == "src" && columns.contains("secret") =>
                {
                    Err(AccessError::Denied("source column".into()))
                }
                _ => Ok(()),
            });
            run("CREATE VIEW safe_result AS SELECT * FROM TABLE(exclude_columns(TABLE(src), DESCRIPTOR(secret)))").await.unwrap();
            for sql in [
                // This service installs only identity. A constant projection also
                // consumes no columns from the required table-function output.
                "CREATE VIEW rejected AS SELECT 1 AS n FROM TABLE(exclude_columns(TABLE(src) t(a,b), DESCRIPTOR(b)))",
                "CREATE VIEW rejected AS SELECT * FROM TABLE(exclude_columns(TABLE(SELECT secret, visible FROM src), DESCRIPTOR(secret)))",
            ] {
                let error = run(sql).await.unwrap_err();
                assert_eq!(error.user_error().unwrap().code().as_str(),"sql.analyze.permission_denied","{sql}");
            }
        },
    ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invoker_view_checks_the_definition_before_creating_or_replacing_the_local_declaration() {
    let (policy, _) = policy();
    let host = control(policy.clone());
    crate::server::with_statement_service_and_control(
        AdmissionConfig {
            query_concurrency_limit: 1,
            waiting_limit: 1,
        },
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        host.clone(),
        async |service, workload, _| {
            let run = async |sql: &str| {
                let session = service
                    .open_coordinator_statement_session(request(&service, &host))
                    .unwrap();
                let result = execute(&session, sql).await;
                session.close();
                workload.wait_until_idle().await;
                result
            };
            run("CREATE VIEW src AS SELECT 1 AS secret").await.unwrap();
            policy.decide(|_, call| match call {
                Call::Catalog(_, CatalogAction::SelectFromColumns { table, columns, .. })
                    if table.table == "src" && columns.contains("secret") =>
                {
                    Err(AccessError::Denied("source column".into()))
                }
                _ => Ok(()),
            });
            let error = run("CREATE VIEW dst AS SELECT secret AS c FROM src")
                .await
                .unwrap_err();
            assert_eq!(
                error.user_error().unwrap().code().as_str(),
                "sql.analyze.permission_denied"
            );
            run("CREATE VIEW dst AS SELECT 2 AS public_value")
                .await
                .unwrap();
            let error = run("CREATE OR REPLACE VIEW dst AS SELECT secret AS c FROM src")
                .await
                .unwrap_err();
            assert_eq!(
                error.user_error().unwrap().code().as_str(),
                "sql.analyze.permission_denied"
            );
            run("CREATE VIEW verified AS SELECT public_value FROM dst")
                .await
                .unwrap();
            policy.decide(|_, _| Ok(()));
            run("CREATE OR REPLACE VIEW dst AS SELECT secret AS c FROM src")
                .await
                .unwrap();
            run("CREATE VIEW replaced AS SELECT c FROM dst")
                .await
                .unwrap();
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn denied_statement_never_reaches_the_connector_or_the_mutation_owner() {
    let (policy, _) = policy();
    policy.decide(|_, call| match call {
        Call::Catalog(catalog, _) if catalog == "lake" => {
            Err(AccessError::Denied("command target".into()))
        }
        _ => Ok(()),
    });
    // No Connector is installed. Reaching a real operation, table generation
    // lookup or storage preparation would fail with a different diagnosis.
    let host = control(policy.clone());
    crate::server::with_statement_service_and_control(
        AdmissionConfig {
            query_concurrency_limit: 1,
            waiting_limit: 1,
        },
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        host.clone(),
        async |mut service, workload, _| {
            service.set_test_topology(crate::query::tests::ready_statement_topology());
            for sql in [
                "INSERT INTO lake.db.t SELECT 1",
                "UPDATE lake.db.t SET v=7 WHERE id=1",
                "DELETE FROM lake.db.t WHERE id=1",
                "DELETE FROM lake.db.t @dev",
                "MERGE INTO lake.db.t AS d USING lake.db.s AS s ON d.id=s.id WHEN MATCHED THEN DELETE",
                "TRUNCATE TABLE lake.db.t",
                "CREATE TABLE lake.db.t AS SELECT 1 AS id",
                "DROP TABLE IF EXISTS lake.db.t",
                "DROP SCHEMA IF EXISTS lake.db CASCADE",
                "ALTER TABLE lake.db.t RENAME COLUMN a TO b",
                "ALTER TABLE lake.db.t EXECUTE optimize_manifests",
                "CREATE BRANCH dev IN TABLE lake.db.t",
                "DROP BRANCH dev IN TABLE lake.db.t",
                "DROP VIEW IF EXISTS lake.db.v",
                "SHOW CREATE TABLE lake.db.t",
            ] {
                let count = policy.calls().len();
                let session = service
                    .open_coordinator_statement_session(request(&service, &host))
                    .unwrap();
                let result = execute(&session, sql).await;
                session.close();
                workload.wait_until_idle().await;
                assert_eq!(workload.admission.snapshot().admitted_queries, 0);
                let error = result.unwrap_err();
                assert_eq!(
                    error.kind(),
                    QueryServiceErrorKind::PermissionDenied,
                    "{sql}: {error:?}"
                );
                let checked = policy.calls()[count..].iter().any(|(_, call)| {
                    matches!(call, Call::Catalog(catalog, _) if catalog == "lake")
                });
                assert!(checked, "{sql}");
            }
        },
    )
    .await;
}

fn finish_rejected_statement(
    outcome: Result<QuerySessionStatement, QueryServiceError>,
) -> QueryServiceError {
    match outcome {
        Err(error) => error,
        Ok(result) => {
            let (output, terminal) = result.into_parts();
            let StatementResult::GovernedError(failed) = output else {
                panic!("statement unexpectedly succeeded");
            };
            let (error, mut owner) = failed.into_parts();
            let _ = owner.fail();
            terminal.complete();
            error
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resource_selection_borrows_the_whole_submission_and_the_prepared_type() {
    use novarocks_access_control::SystemAction;
    use novarocks_query::session_value::{PreparedStatementDefinition, PreparedStatementSnapshot};
    use novarocks_resource_group_types::QueryType;

    crate::server::with_statement_service(
        Default::default(),
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        async |mut service, _, request| {
            service.set_test_topology(crate::query::tests::ready_statement_topology());
            let manager = selection::Selections::install(&mut service);
            let workload = service.statement_service().clone();
            let snapshot = PreparedStatementSnapshot::new(vec![(
                "p".into(),
                PreparedStatementDefinition::new(Arc::from(
                    "WITH SESSION query_priority = 7 SELECT 1",
                )),
            )])
            .unwrap();
            for raw in [
                "EXECUTE p",
                "EXECUTE p  ",
                "EXECUTE p\n",
                "/* original */ WITH SESSION query_priority = 7 SELECT 1;  ",
                "EXECUTE IMMEDIATE 'WITH SESSION query_priority = ? SELECT 1' USING 7",
            ] {
                let policy = Arc::new(TestPolicy::default());
                policy.decide(|_, call| match call {
                    Call::System(SystemAction::SetSystemSessionProperty(_)) => {
                        Err(AccessError::Denied("assignment".into()))
                    }
                    _ => Ok(()),
                });
                let (id, identity, value) = request(service.query_control(), "alice").into_parts();
                let input = StatementSessionRequest::new(
                    id,
                    identity,
                    value.with_prepared_statements(snapshot.clone()),
                    policy,
                );
                let session = service.open_coordinator_statement_session(input).unwrap();
                let error = finish_rejected_statement(session.execute_statement(raw).await);
                assert_eq!(
                    error.kind(),
                    QueryServiceErrorKind::PermissionDenied,
                    "{raw:?} {error:?}"
                );
                assert_eq!(
                    manager.take_calls(),
                    [(raw.to_owned(), Some(QueryType::Select))]
                );
                session.close();
            }
            let session = service
                .open_coordinator_statement_session(request(service.query_control(), "alice"))
                .unwrap();
            assert!(session.execute_statement("EXECUTE missing").await.is_err());
            assert!(manager.take_calls().is_empty());
            assert!(manager.configured().is_empty());
            session.close();
            assert_eq!(workload.admission.snapshot().admitted_queries, 0);
            assert_eq!(workload.admission.snapshot().queued_queries, 0);
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_execute_queues_with_the_target_query_priority() {
    use novarocks_access_control::SystemAction;
    use novarocks_query::session_value::{
        PreparedStatementDefinition, PreparedStatementSnapshot, SessionValue,
    };
    use novarocks_resource_group_types::QueryType;

    crate::server::with_statement_service(
        AdmissionConfig {
            query_concurrency_limit: 1,
            waiting_limit: 1,
        },
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        async |mut service, _, request| {
            service.set_test_topology(crate::query::tests::ready_statement_topology());
            let manager = selection::Selections::install(&mut service);
            let workload = service.statement_service().clone();
            let holder = service
                .open_coordinator_statement_session(request(service.query_control(), "alice"))
                .unwrap();
            // Keep the sole running place until all submissions have settled.
            let held = holder
                .execute_statement("SET SESSION query_priority = 1")
                .await
                .unwrap();
            assert_eq!(workload.admission.snapshot().admitted_queries, 1);

            assert_eq!(manager.take_calls().len(), 1);
            for (outer, inner) in [(3, 0), (0, 3)] {
                let target = format!("WITH SESSION query_priority = {inner} SELECT 1");
                let snapshot = PreparedStatementSnapshot::new(vec![(
                    "p".into(),
                    PreparedStatementDefinition::new(Arc::from(target.as_str())),
                )])
                .unwrap();
                for (sql, query_type, expected_priority, expected_checks) in [
                    (format!("EXPLAIN {target}"), QueryType::Explain, outer, 1),
                    (format!("EXPLAIN ANALYZE {target}"), QueryType::Select, outer, 1),
                    ("DESCRIBE INPUT p".to_owned(), QueryType::Describe, outer, 1),
                    ("DESCRIBE OUTPUT p".to_owned(), QueryType::Describe, outer, 1),
                    ("CREATE TABLE ice.db.created AS SELECT 1 AS id".to_owned(), QueryType::Insert, outer, 1),
                    ("EXECUTE p".to_owned(), QueryType::Select, inner, 2),
                    (format!("EXECUTE IMMEDIATE '{target}'"), QueryType::Select, inner, 2),
                ] {
                    let policy = Arc::new(TestPolicy::default());
                    let (id, identity, value) =
                        request(service.query_control(), "alice").into_parts();
                    let value = SessionValue::try_new(
                        None,
                        None,
                        vec![("query_priority".into(), outer.to_string())],
                        None,
                        *value.presentation(),
                    )
                    .unwrap()
                    .with_prepared_statements(snapshot.clone());
                    let input = StatementSessionRequest::new(id, identity, value, policy.clone());
                    let session = service.open_coordinator_statement_session(input).unwrap();
                    let observe = async {
                        let run = session.execute_statement(&sql);
                        tokio::pin!(run);
                        tokio::select! {
                            result = &mut run => (false, result),
                            () = async {
                                while workload.admission.snapshot().queued_queries == 0 {
                                    tokio::task::yield_now().await;
                                }
                            } => {
                                session.cancel_current(QueryCancellationReason::ClientCancelRequested);
                                (true, run.await)
                            }
                        }
                    };
                    let (queued, outcome) =
                        tokio::time::timeout(std::time::Duration::from_secs(10), observe)
                            .await
                            .unwrap_or_else(|_| panic!("did not settle outer={outer}, {sql}"));
                    let error = finish_rejected_statement(outcome);
                    assert_eq!(manager.take_calls(), [(sql.clone(), Some(query_type))]);
                    assert_eq!(manager.configured(), [1, 2]);
                    assert_eq!(
                        queued,
                        expected_priority > 0,
                        "outer={outer}, {sql}: {error:?}"
                    );
                    if queued {
                        assert_eq!(error.kind(), QueryServiceErrorKind::Interrupted, "{sql}");
                    } else {
                        assert_eq!(
                            error.user_error().unwrap().code().as_str(),
                            "query.execution.non_positive_query_priority",
                            "{sql}: {error:?}"
                        );
                    }
                    let assignment = Call::System(SystemAction::SetSystemSessionProperty(
                        "query_priority".into(),
                    ));
                    // All statements authorize the header. Only EXECUTE reaches its
                    // target's override before the queue decision.
                    assert_eq!(
                        policy
                            .calls()
                            .iter()
                            .filter(|(_, call)| *call == assignment)
                            .count(),
                        expected_checks,
                        "{sql}"
                    );
                    session.close();
                    assert_eq!(workload.admission.snapshot().admitted_queries, 1);
                    assert_eq!(workload.admission.snapshot().queued_queries, 0);
                }
            }
            let (result, terminal) = held.into_parts();
            let StatementResult::GovernedCompletion(completion) = result else {
                panic!("holder SET must complete");
            };
            let (_, mut owner) = completion.into_parts();
            let _ = owner.seal_success_visibility();
            let _ = owner.complete();
            terminal.complete();
            holder.close();
            assert_eq!(workload.admission.snapshot().admitted_queries, 0);
        },
    )
    .await;
}

fn claimed_session(
    service: &CoordinatorQueryService,
    request: StatementSessionRequest,
    policy: Arc<TestPolicy>,
) -> (ClientQueryRegistration, Arc<CoordinatorQuerySession>) {
    let control = service.query_control();
    let (id, identity, value) = request.into_parts();
    let registration = control
        .register_client_query(
            id.clone(),
            identity.clone(),
            Default::default(),
            None,
            ClientQueryTime::now(),
        )
        .unwrap();
    let ClientQueryStart::Claimed(claim) =
        control.claim_client_query(&registration, ClientQueryTime::now())
    else {
        panic!("original claim missing");
    };
    let input =
        StatementSessionRequest::new(id, identity, value, policy).with_client_query_claim(claim);
    let session = service.open_coordinator_statement_session(input).unwrap();
    (registration, session)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claimed_property_failures_keep_selection_inputs_without_admission_events() {
    use novarocks_access_control::SystemAction;
    use novarocks_query::query_control::ClientQueryFailure;
    use novarocks_resource_group_types::QueryType;

    crate::server::with_statement_service(
        Default::default(),
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        async |mut service, _, request| {
            service.set_test_topology(crate::query::tests::ready_statement_topology());
            let manager = selection::Selections::install(&mut service);
            let workload = service.statement_service().clone();
            let control = service.query_control();
            for (sql, expected_property) in [
                ("WITH SESSION required_workers_count = NULL SELECT 1", None),
                (
                    "WITH SESSION query_priority = 7 SELECT 1",
                    Some("query_priority"),
                ),
            ] {
                let policy = Arc::new(TestPolicy::default());
                policy.decide(|_, call| match call {
                    Call::System(SystemAction::SetSystemSessionProperty(_)) => {
                        Err(AccessError::Denied("assignment".into()))
                    }
                    _ => Ok(()),
                });
                let (registration, session) =
                    claimed_session(&service, request(control, "alice"), policy.clone());
                let error = finish_rejected_statement(session.execute_statement(sql).await);
                assert_eq!(
                    manager.take_calls(),
                    [(sql.to_owned(), Some(QueryType::Select))]
                );
                assert!(manager.configured().is_empty());
                let calls = policy.calls();
                let checks: Vec<_> = calls
                    .iter()
                    .filter_map(|(_, call)| match call {
                        Call::System(SystemAction::SetSystemSessionProperty(name)) => {
                            Some(name.as_str())
                        }
                        _ => None,
                    })
                    .collect();
                assert_eq!(checks, expected_property.as_slice(), "{sql}");
                let (code, name) = if expected_property.is_none() {
                    assert_eq!(
                        error.user_error().unwrap().code().as_str(),
                        "sql.admit.invalid_session_property"
                    );
                    (14, "INVALID_SESSION_PROPERTY")
                } else {
                    assert_eq!(error.kind(), QueryServiceErrorKind::PermissionDenied);
                    (4, "PERMISSION_DENIED")
                };
                let admission = &registration
                    .admission()
                    .expect("claimed statement")
                    .admission;
                assert!(admission.group().is_none());
                assert!(admission.queued_at().is_none());
                assert!(admission.granted_at().is_none());
                assert!(admission.released_at().is_none());
                assert_eq!(workload.admission.snapshot().admitted_queries, 0);
                assert_eq!(workload.admission.snapshot().queued_queries, 0);
                session.close();
                let failure = ClientQueryConclusion::Failed(ClientQueryFailure {
                    code,
                    name,
                    error_type: "USER_ERROR",
                });
                assert_eq!(
                    control.settle_client_query(
                        &registration,
                        failure.clone(),
                        ClientQueryTime::now(),
                    ),
                    Some(failure)
                );
            }
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claimed_query_property_authorization_cancels_before_queue() {
    use novarocks_access_control::SystemAction;
    use novarocks_query::query_control::ManagementCancellationRequest;
    crate::server::with_statement_service(
        AdmissionConfig {
            query_concurrency_limit: 1,
            ..Default::default()
        },
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        async |mut service, _, request| {
            service.set_test_topology(crate::query::tests::ready_statement_topology());
            let manager = selection::Selections::install(&mut service);
            let workload = service.statement_service().clone();
            let control = service.query_control();
            for (sql, blocked) in [
                ("WITH SESSION query_priority = 7 SELECT 1", "query_priority"),
                (
                    "WITH SESSION query_priority = 7, task_concurrency = 2 SELECT 1",
                    "task_concurrency",
                ),
            ] {
                let configured = manager.configured();
                let policy = Arc::new(TestPolicy::default());
                let (registration, session) =
                    claimed_session(&service, request(control, "alice"), policy.clone());
                let property =
                    |name: &str| Call::System(SystemAction::SetSystemSessionProperty(name.into()));
                let (entered, release) = policy.suspend(property(blocked));
                let run = session.execute_statement(sql);
                tokio::pin!(run);
                tokio::select! {
                    entered = entered => entered.unwrap(),
                    _ = &mut run => panic!("statement escaped property authorization"),
                }
                // Preparation registers the original statement before it submits to admission.
                let admission = &registration
                    .admission()
                    .expect("claimed statement")
                    .admission;
                assert!(admission.group().is_none());
                assert!(admission.queued_at().is_none());
                assert!(admission.granted_at().is_none());
                assert_eq!(workload.admission.snapshot().admitted_queries, 0);
                assert_eq!(workload.admission.snapshot().queued_queries, 0);
                let checked = control
                    .authorize_query_cancellation(
                        session.access(),
                        registration.id().as_str(),
                        ManagementCancellationRequest::Cancel {
                            user: "alice".into(),
                        },
                        ClientQueryTime::now(),
                    )
                    .await
                    .unwrap();
                let receipt = control
                    .cancel_authorized_query(checked, ClientQueryTime::now())
                    .unwrap()
                    .unwrap();
                // Cancellation may already have dropped the pending policy future.
                let _ = release.send(Ok(()));
                let error = finish_rejected_statement(run.await);
                assert_eq!(
                    error.kind(),
                    QueryServiceErrorKind::Interrupted,
                    "{sql} {error:?}"
                );
                let calls = policy.calls();
                for name in ["query_priority", "task_concurrency"] {
                    assert_eq!(
                        calls
                            .iter()
                            .filter(|(_, call)| *call == property(name))
                            .count(),
                        usize::from(name == "query_priority" || name == blocked),
                        "{sql} {calls:?}"
                    );
                }
                assert!(admission.group().is_none());
                assert!(admission.queued_at().is_none());
                assert!(admission.granted_at().is_none());
                assert!(admission.released_at().is_none());
                assert_eq!(manager.take_calls().len(), 1);
                assert_eq!(manager.configured(), configured);
                session.close();
                assert_eq!(
                    control.settle_client_query(
                        &registration,
                        ClientQueryConclusion::Finished,
                        ClientQueryTime::now()
                    ),
                    Some(ClientQueryConclusion::ManagementCancellation(receipt))
                );
                assert_eq!(workload.admission.snapshot().admitted_queries, 0);
                assert_eq!(workload.admission.snapshot().queued_queries, 0);
                let successor = service
                    .open_coordinator_statement_session(request(control, "alice"))
                    .unwrap();
                execute(&successor, "SET SESSION query_priority = 1")
                    .await
                    .unwrap();
                successor.close();
                assert_eq!(manager.take_calls().len(), 1);
                assert_eq!(manager.configured(), [1, 2]);
                assert_eq!(workload.admission.snapshot().admitted_queries, 0);
            }
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claimed_statement_publishes_what_it_actually_runs_with() {
    use novarocks_resource_group_types::QueryType;

    crate::server::with_statement_service(
        Default::default(),
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        async |mut service, _, request| {
            service.set_test_topology(crate::query::tests::ready_statement_topology());
            let control = service.query_control();
            let policy = Arc::new(TestPolicy::default());

            let (registration, session) =
                claimed_session(&service, request(control, "alice"), policy.clone());
            execute(&session, "EXPLAIN (TYPE LOGICAL, FORMAT JSON) SELECT 1")
                .await
                .unwrap();
            let facts = registration.facts().unwrap();
            assert_eq!(facts.query_type(), Some(QueryType::Explain));
            assert_eq!(facts.update_type(), None);
            assert_eq!(facts.prepared_text(), None);
            assert!(facts.time_zone().is_some());
            assert!(facts.properties().is_empty());
            assert_eq!(facts.warnings()[0].name, "DEPRECATED_SYNTAX");
            session.close();

            let (registration, session) =
                claimed_session(&service, request(control, "alice"), policy.clone());
            assert!(session.execute_statement("SELEC 1").await.is_err());
            let facts = registration.facts().unwrap();
            assert!(facts.query_type().is_none() && facts.time_zone().is_none());
            session.close();

            let (registration, session) =
                claimed_session(&service, request(control, "alice"), policy);
            let facts = registration.facts().unwrap();
            let body = "WITH SESSION time_zone_id = 'Asia/Tokyo', query_priority = 7 SELECT 1";
            let sql = format!("EXECUTE IMMEDIATE '{}'", body.replace('\'', "''"));
            let run = session.execute_statement(&sql);
            let published = async {
                while facts.properties().is_empty() {
                    tokio::task::yield_now().await;
                }
            };
            tokio::pin!(run);
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                tokio::select! {
                    biased;
                    () = published => {}
                    _ = &mut run => {}
                }
            })
            .await
            .unwrap();
            session.cancel_current(QueryCancellationReason::ClientCancelRequested);
            assert_eq!(facts.query_type(), Some(QueryType::Select));
            assert_eq!(facts.prepared_text(), Some(body));
            assert_eq!(facts.time_zone(), Some("Asia/Tokyo"));
            assert_eq!(
                facts.properties(),
                &[
                    ("query_priority".to_owned(), "7".to_owned()),
                    ("time_zone_id".to_owned(), "Asia/Tokyo".to_owned()),
                ]
                .into()
            );
        },
    )
    .await;
}
