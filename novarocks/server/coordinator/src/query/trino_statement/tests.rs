// SPDX-License-Identifier: Apache-2.0

use super::*;
use novarocks_access_control::{
    AccessError, AccessSubject, CatalogAction, StatementAccess, TableName,
};
use novarocks_access_control_testkit::{Call, TestPolicy};
use novarocks_workload_control::WorkloadConfig;

mod operation_access;
mod planning_limit;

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
        service.query_control.mint_client_query_id(),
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
    let (output, terminal) = session
        .execute_trino_one_statement(Arc::from(sql))
        .await?
        .into_parts();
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
            .with_system_policies(vec![policy], false)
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
        WorkloadConfig {
            query_concurrency_limit: 1,
            waiting_limit: 1,
        },
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        host.clone(),
        async |mut service, workload, _| {
            service.session_catalog_resolver = Arc::new(Catalog);
            let session = service
                .open_coordinator_statement_session(request(&service, &host))
                .unwrap();
            let initial = || {
                let state = session.state.lock().unwrap();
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
            workload.wait_until_no_root_responsibilities().await;
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invoker_view_checks_the_definition_before_creating_or_replacing_the_local_declaration() {
    let (policy, _) = policy();
    let host = control(policy.clone());
    crate::server::with_statement_service_and_control(
        WorkloadConfig {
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
                workload.wait_until_no_root_responsibilities().await;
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
        WorkloadConfig {
            query_concurrency_limit: 1,
            waiting_limit: 1,
        },
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        host.clone(),
        async |mut service, workload, _| {
            service.topology = crate::query::tests::ready_statement_topology();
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
                workload.wait_until_no_root_responsibilities().await;
                assert_eq!(workload.snapshot().admitted_queries, 0);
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
