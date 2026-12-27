// SPDX-License-Identifier: Apache-2.0

//! Role integration tests for statement admission, dispatch and settlement.
use super::*;
use novarocks_query::{
    service::{operation_access, preparation_plan},
    session::{QuerySessionStatement, StatementOutputShape},
    sql::trino_admission::{TrinoStatementAction, TrinoStatementPreparation},
    statement_kind::StatementKind,
};
pub(super) mod tests;

#[cfg(test)]
mod explain_delete_tests {
    use super::*;
    use novarocks_query::sql::trino_admission::admit_trino_statement;

    #[test]
    fn explain_delete_uses_the_original_local_result() {
        let sql = "EXPLAIN DELETE FROM lake.db.t WHERE part >= 10";
        let parsed = novarocks_sql_parser::parser::parse_statement(sql).unwrap();
        let TrinoStatementAction::Prepare(preparation) =
            admit_trino_statement(sql, parsed).unwrap()
        else {
            panic!("expected EXPLAIN DELETE preparation");
        };
        let plan = preparation_plan(&preparation).unwrap();
        assert_eq!(plan.admission.kind, StatementKind::Explain);
        assert_eq!(plan.admission.shape, StatementOutputShape::ResultSet);
        assert_eq!(plan.window_class, ResultWindowClass::Local);
    }
}

#[cfg(test)]
mod branch_delete_tests {
    use super::*;
    use novarocks_query::sql::trino_admission::admit_trino_statement;

    #[test]
    fn delete_enters_the_original_root_before_selecting_compute() {
        for (sql, window_class) in [
            ("DELETE FROM lake.db.t", ResultWindowClass::Local),
            (
                "DELETE FROM lake.db.t WHERE FALSE",
                ResultWindowClass::Internal,
            ),
            (
                "DELETE FROM lake.db.t WHERE id = 9",
                ResultWindowClass::Internal,
            ),
        ] {
            let statement = novarocks_sql_parser::parser::parse_statement(sql).unwrap();
            let TrinoStatementAction::Prepare(preparation) =
                admit_trino_statement(sql, statement).unwrap()
            else {
                panic!("expected typed DELETE preparation");
            };
            let plan = preparation_plan(&preparation).unwrap();
            assert_eq!(plan.admission.kind, StatementKind::Delete);
            assert_eq!(plan.window_class, window_class);
        }
    }

    #[test]
    fn whole_branch_delete_uses_the_same_target_with_delete_completion() {
        let sql = "DELETE FROM lake.db.t @dev";
        let parsed = novarocks_sql_parser::parser::parse_statement(sql).unwrap();
        let TrinoStatementAction::Prepare(preparation) =
            admit_trino_statement(sql, parsed).unwrap()
        else {
            panic!("expected whole-branch preparation");
        };
        let plan = preparation_plan(&preparation).unwrap();
        assert_eq!(plan.admission.kind, StatementKind::Delete);
        assert_eq!(plan.admission.shape, StatementOutputShape::Rows);
        assert_eq!(plan.window_class, ResultWindowClass::Local);

        let TrinoStatementPreparation::DeleteEntireBranch { table, branch } = preparation else {
            panic!("expected whole-branch delete preparation");
        };
        assert_eq!(table.parts, ["lake", "db", "t"]);
        assert_eq!(branch, "dev");
    }
}

#[cfg(test)]
mod call_routing_tests {
    use super::*;
    use novarocks_query::sql::trino_admission::procedure_not_registered;

    fn name(sql: &str) -> ast::ObjectName {
        let ast::TrinoStatement::Call(call) =
            novarocks_sql_parser::parser::parse_statement(sql).unwrap()
        else {
            panic!("expected CALL");
        };
        call.name
    }

    #[test]
    fn document_expiry_uses_the_original_statement_root_for_projection_settlement() {
        for (procedure, expected_window, expected_shape) in [
            (
                "novarocks_mv_document_expiry",
                if cfg!(novarocks_dev_controls) {
                    ResultWindowClass::Internal
                } else {
                    ResultWindowClass::Local
                },
                if cfg!(novarocks_dev_controls) {
                    StatementOutputShape::Empty
                } else {
                    StatementOutputShape::UndeterminedCall
                },
            ),
            (
                "novarocks_imv_stateless_rebuild",
                ResultWindowClass::Local,
                StatementOutputShape::UndeterminedCall,
            ),
        ] {
            let sql = format!("CALL ice.system.{procedure}()");
            let ast::TrinoStatement::Call(call) =
                novarocks_sql_parser::parser::parse_statement(&sql).unwrap()
            else {
                panic!("expected CALL");
            };
            let plan = preparation_plan(&TrinoStatementPreparation::Call(call)).unwrap();
            assert_eq!(plan.window_class, expected_window);
            assert_eq!(plan.admission.kind, StatementKind::Call);
            assert_eq!(plan.admission.shape, expected_shape);
        }
    }

    #[test]
    fn development_calls_resolve_only_with_development_controls() {
        for procedure in [
            "novarocks_mv_document_expiry",
            "novarocks_imv_stateless_rebuild",
        ] {
            assert_eq!(
                novarocks_query::sql::materialized_view::owns_typed_call(&name(&format!(
                    "CALL ice.system.{procedure}()"
                ))),
                cfg!(novarocks_dev_controls)
            );
        }
    }

    #[test]
    fn unknown_procedure_reports_its_normalized_name() {
        let name = name("CALL ice.system.UNKNOWN_PROC()");
        assert!(!novarocks_query::sql::materialized_view::owns_typed_call(
            &name
        ));
        let error = procedure_not_registered(&name);
        let user_error = error.user_error().expect("typed user error");
        assert_eq!(user_error.code().as_str(), "sql.admit.procedure_not_found");
        assert_eq!(
            user_error.message(),
            "Procedure not registered: system.unknown_proc"
        );
    }
}

#[cfg(test)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_missing_table_does_not_reach_the_catalog_until_granted() {
    use novarocks_query_admission::AdmissionConfig;
    use std::sync::atomic::{AtomicUsize, Ordering};
    crate::server::with_statement_service(
        AdmissionConfig {
            query_concurrency_limit: 1,
            waiting_limit: 1,
        },
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        async |mut service, workload, request| {
            service.set_test_topology(super::tests::ready_statement_topology());
            let catalog = Arc::new(AtomicUsize::new(0));
            service.compiler_for_test().catalog_requests.count = Some(catalog.clone());
            let open = || {
                service
                    .open_coordinator_statement_session(request(service.query_control(), "root"))
                    .unwrap()
            };

            // Keep a successful local command unconsumed while the next
            // statement and the rejected submissions use the same entry.
            let first = open();
            let completed = first
                .execute_statement("SET SESSION query_max_run_time = '30s'")
                .await
                .unwrap();
            assert_eq!(workload.admission.snapshot().admitted_queries, 1);
            let missing = "SELECT * FROM system.runtime.no_such_relation";
            let second = open();
            let pending = second.execute_statement(missing);
            tokio::pin!(pending);
            assert!(futures::poll!(&mut pending).is_pending());
            assert_eq!(workload.admission.snapshot().queued_queries, 1);
            for sql in [
                missing,
                "SET SESSION query_max_run_time = '1s'",
                "PREPARE probe FROM SELECT 1",
                "CALL system.runtime.kill_query('missing')",
            ] {
                let third = open();
                let error = third
                    .execute_statement(sql)
                    .await
                    .err()
                    .unwrap_or_else(|| panic!("queue rejection expected for {sql}"));
                assert_eq!(
                    error.user_error().unwrap().code().as_str(),
                    "query.execution.query_queue_full",
                    "{sql}: {error:?}"
                );
                third.close();
            }
            let invalid = open();
            let syntax = invalid
                .execute_statement("SELECT * FROM")
                .await
                .err()
                .expect("syntax");
            assert!(
                syntax
                    .user_error()
                    .unwrap()
                    .code()
                    .as_str()
                    .starts_with("sql.parse.")
            );
            invalid.close();
            assert_eq!(workload.admission.snapshot().queued_queries, 1);
            assert_eq!(catalog.load(Ordering::SeqCst), 0);

            let (result, terminal) = completed.into_parts();
            let StatementResult::GovernedCompletion(completion) = result else {
                panic!("SET must complete")
            };
            let (_, mut protocol) = completion.into_parts();
            let _ = protocol.seal_success_visibility();
            let _ = protocol.complete();
            terminal.complete();
            first.close();
            let (result, terminal) =
                tokio::time::timeout(std::time::Duration::from_secs(10), pending)
                    .await
                    .unwrap()
                    .unwrap()
                    .into_parts();
            let StatementResult::GovernedError(result) = result else {
                panic!("missing relation must fail")
            };
            let (error, mut protocol) = result.into_parts();
            assert!(catalog.load(Ordering::SeqCst) > 0, "{error:?}");
            assert_eq!(
                error.user_error().unwrap().code().as_str(),
                "sql.analyze.unknown_table",
                "{error:?}"
            );
            let _ = protocol.fail();
            terminal.complete();
            second.close();
            assert_eq!(workload.admission.snapshot().admitted_queries, 0);
            assert_eq!(workload.admission.snapshot().queued_queries, 0);
        },
    )
    .await;
}

#[cfg(test)]
#[tokio::test(flavor = "current_thread")]
async fn a_cancelled_use_cannot_replace_the_next_generation_or_its_output() {
    use novarocks_query::sql::catalog::SessionCatalogPort;
    use novarocks_query::sql::session::registry::{
        SessionCatalogPropertyAdmission, SessionCatalogPropertyPort,
    };
    use novarocks_query_admission::AdmissionConfig;
    use tokio::sync::Notify;
    #[derive(Default)]
    struct Catalog {
        entered: Notify,
        release: Notify,
        exited: Notify,
        calls: std::sync::atomic::AtomicUsize,
    }
    impl SessionCatalogPropertyPort for Catalog {
        fn session_property_catalog(
            &self,
            _: &str,
        ) -> Result<SessionCatalogPropertyAdmission, QueryServiceError> {
            panic!("USE does not need session properties")
        }
    }
    #[async_trait::async_trait]
    impl SessionCatalogPort for Catalog {
        fn database_exists(&self, name: &str) -> Result<bool, QueryServiceError> {
            Ok(name == "next_db")
        }
        fn require_external_catalog_ready(&self, catalog: &str) -> Result<(), QueryServiceError> {
            assert_eq!(catalog, "lake");
            Ok(())
        }
        async fn external_namespace_exists(
            &self,
            _: novarocks_connector_api::connector::ConnectorRequestContext,
            _: &novarocks_query::admitted_query_context::QueryResultCapacityBinding,
            catalog: &str,
            database: &str,
        ) -> Result<bool, QueryServiceError> {
            assert_eq!((catalog, database), ("lake", "old_db"));
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.entered.notify_one();
            self.release.notified().await;
            self.exited.notify_one();
            Ok(true)
        }
    }
    crate::server::with_statement_service(
        AdmissionConfig {
            query_concurrency_limit: 1,
            waiting_limit: 1,
        },
        std::time::Duration::from_millis(20),
        async |mut service, workload, request| {
            let catalog = Arc::new(Catalog::default());
            service.set_test_catalogs(catalog.clone());
            service.set_test_topology(super::tests::ready_statement_topology());
            let first = request(service.query_control(), "root");
            let admission = first.admission();
            let session = service.open_coordinator_statement_session(first).unwrap();
            let use_old = session.execute_statement("USE lake.old_db");
            tokio::pin!(use_old);
            tokio::select! {
                _ = catalog.entered.notified() => (),
                _ = &mut use_old => panic!("USE escaped its original lookup"),
            }
            let first_shape = admission.current().unwrap();
            tokio::time::pause();
            session.cancel_current(QueryCancellationReason::ClientCancelRequested);
            assert!(futures::poll!(&mut use_old).is_pending());
            // Check both sides of the configured cut. Resume the host clock
            // before joining supervisor services.
            let tick = std::time::Duration::from_millis(1);
            tokio::time::advance(service.query_control().termination_timeout() - tick).await;
            assert!(futures::poll!(&mut use_old).is_pending());
            tokio::time::advance(tick).await;
            tokio::time::resume();
            assert!(use_old.await.is_err());
            assert_eq!(workload.admission.snapshot().admitted_queries, 0);
            assert_ne!(session.session_state().explicit_database(), Some("old_db"));

            let (result, terminal) = session
                .execute_statement("USE default_catalog.next_db")
                .await
                .unwrap()
                .into_parts();
            let StatementResult::GovernedCompletion(completed) = result else {
                panic!("second USE must succeed")
            };
            let (_, mut owner) = completed.into_parts();
            let _ = owner.complete();
            terminal.complete();
            assert_eq!(session.session_state().explicit_database(), Some("next_db"));
            let (result, terminal) = session
                .execute_statement("SELECT * FROM system.runtime.no_such_relation")
                .await
                .unwrap()
                .into_parts();
            let StatementResult::GovernedError(failed) = result else {
                panic!("expected missing table")
            };
            let (error, mut owner) = failed.into_parts();
            assert_eq!(
                error.user_error().unwrap().code().as_str(),
                "sql.analyze.unknown_table"
            );
            assert_ne!(session.current_admission().shape, first_shape.shape);
            assert_eq!(admission.current(), Some(first_shape));
            catalog.release.notify_one();
            catalog.exited.notified().await;
            let _ = owner.fail();
            terminal.complete();
            session.close();
            workload.wait_until_idle().await;
            assert_eq!(session.session_state().explicit_database(), Some("next_db"));
            assert_eq!(workload.admission.snapshot().admitted_queries, 0);
            assert_eq!(catalog.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        },
    )
    .await;
}

/// The exact transition from command preparation to another domain owner
/// is private. Keep a real admitted statement and its DispatchExecutor job
/// on either side of that transition for both result window classes.
#[tokio::test]
async fn prepared_insert_and_table_execute_only_transfer_live_preparations() {
    use novarocks_query::sql::trino_admission::admit_trino_statement;
    use novarocks_query_admission::AdmissionConfig;

    crate::server::with_statement_service(
        AdmissionConfig {
            query_concurrency_limit: 1,
            waiting_limit: 1,
        },
        std::time::Duration::from_millis(20),
        async |service, workload, request| {
            for sql in [
                "INSERT INTO t SELECT 1",
                "ALTER TABLE t EXECUTE expire_snapshots(retention_threshold => '7d')",
            ] {
                for cancel in [true, false] {
                    let parsed = novarocks_sql_parser::parser::parse_statement(sql).unwrap();
                    let TrinoStatementAction::Prepare(preparation) =
                        admit_trino_statement(sql, parsed).unwrap()
                    else {
                        panic!("expected preparation")
                    };
                    let plan = preparation_plan(&preparation).unwrap();
                    let session = service
                        .open_coordinator_statement_session(request(
                            service.query_control(),
                            "root",
                        ))
                        .unwrap();
                    let (mut statement, state, _) = session
                        .admit_for_test(&Arc::from(sql), &plan, ResourceGroup::Global)
                        .await
                        .unwrap();
                    let decision = statement.decision().clone();
                    let window = statement.result_window_alias().unwrap();
                    let context = session.command_context_for_test(&state, plan.admission);
                    let (entered, started) = tokio::sync::oneshot::channel();
                    let (release, gate) = std::sync::mpsc::channel();
                    let (advanced, after) = tokio::sync::oneshot::channel();
                    let call = session.run_command_for_test(decision.clone(), async move {
                        let (result, _) = context
                            .prepare_for_test(&mut statement, window, move || {
                                entered.send(()).unwrap();
                                gate.recv().unwrap();
                                Ok(17)
                            })
                            .await?;
                        let _ = advanced.send(result.is_ok());
                        result.map_err(routed_execution_service_error)?;
                        Ok(statement)
                    });
                    tokio::pin!(call);
                    tokio::select! {
                        result = started => result.unwrap(),
                        _ = &mut call => panic!("command returned before CPU release"),
                    }
                    assert_eq!(workload.admission.snapshot().admitted_queries, 1);
                    if cancel {
                        tokio::time::pause();
                        session.cancel_current(QueryCancellationReason::ClientCancelRequested);
                        assert!(futures::poll!(&mut call).is_pending());
                        // Check both sides of the configured cut. Resume the host clock
                        // before joining supervisor services.
                        let tick = std::time::Duration::from_millis(1);
                        tokio::time::advance(service.query_control().termination_timeout() - tick)
                            .await;
                        assert!(futures::poll!(&mut call).is_pending());
                        tokio::time::advance(tick).await;
                        tokio::time::resume();
                        assert!(call.await.is_err());
                        assert!(decision.is_frozen());
                        assert_eq!(workload.admission.snapshot().admitted_queries, 0);
                        release.send(()).unwrap();
                        assert!(!after.await.unwrap());
                    } else {
                        release.send(()).unwrap();
                        let owner = call.await.unwrap();
                        assert!(after.await.unwrap());
                        let _ = owner.finish();
                    }
                    session.close();
                    workload.wait_until_idle().await;
                    assert_eq!(workload.admission.snapshot().admitted_queries, 0);
                }
            }
        },
    )
    .await;
}

#[cfg(test)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claimed_execution_authorization_is_interruptible_and_precedes_parsing_and_admission() {
    use novarocks_access_control::{AccessError, SystemAction};
    use novarocks_access_control_testkit::{Call, TestPolicy};
    use novarocks_query::{
        query_control::{
            ClientQueryConclusion, ClientQueryStart, ClientQueryTime, ManagementCancellationRequest,
        },
        session::StatementSessionRequest,
    };
    crate::server::with_statement_service(
        Default::default(),
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        async |service, workload, request| {
            let control = service.query_control();
            let policy = Arc::new(TestPolicy::default());
            for (case, expected) in [
                ("deny", QueryServiceErrorKind::PermissionDenied),
                ("offline", QueryServiceErrorKind::Unavailable),
                ("id", QueryServiceErrorKind::Interrupted),
                ("stop", QueryServiceErrorKind::Interrupted),
                ("abandon", QueryServiceErrorKind::Interrupted),
                ("allow", QueryServiceErrorKind::Parse),
            ] {
                let (id, identity, value) = request(control, "alice").into_parts();
                let registration = control
                    .register_client_query(
                        id.clone(),
                        identity.clone(),
                        None,
                        None,
                        ClientQueryTime::now(),
                    )
                    .unwrap();
                let ClientQueryStart::Claimed(claim) =
                    control.claim_client_query(&registration, ClientQueryTime::now())
                else {
                    panic!("original claim missing")
                };
                let input =
                    StatementSessionRequest::new(id.clone(), identity, value, policy.clone())
                        .with_client_query_claim(claim);
                let admission = input.admission();
                let session = service.open_coordinator_statement_session(input).unwrap();
                let (entered, release) =
                    policy.suspend(Call::System(SystemAction::ExecuteQuery(id.as_str().into())));
                let execute = session.execute_statement("SELECT * FROM");
                tokio::pin!(execute);
                tokio::select! {
                    entered = entered => entered.unwrap(),
                    _ = &mut execute => panic!("statement escaped authorization"),
                };
                assert_eq!(workload.admission.snapshot().admitted_queries, 0);
                assert_eq!(workload.admission.snapshot().queued_queries, 0);
                assert!(admission.current().is_none());
                match case {
                    "deny" => release
                        .send(Err(AccessError::Denied("execute".into())))
                        .unwrap(),
                    "offline" => release
                        .send(Err(AccessError::SourceUnavailable("offline".into())))
                        .unwrap(),
                    "allow" => release.send(Ok(())).unwrap(),
                    _ => {
                        if case == "id" {
                            let checked = control
                                .authorize_query_cancellation(
                                    session.access(),
                                    id.as_str(),
                                    ManagementCancellationRequest::Cancel {
                                        user: "alice".into(),
                                    },
                                    ClientQueryTime::now(),
                                )
                                .await
                                .unwrap();
                            assert!(
                                control
                                    .cancel_authorized_query(checked, ClientQueryTime::now())
                                    .unwrap()
                                    .is_some()
                            );
                        } else {
                            session.cancel_current(if case == "stop" {
                                QueryCancellationReason::ClientCancelRequested
                            } else {
                                QueryCancellationReason::ClientDisconnected
                            });
                        }
                        assert!(!release.is_closed());
                        let result = futures::poll!(&mut execute);
                        let std::task::Poll::Ready(Err(error)) = result else {
                            panic!("cancellation must release the blocked check")
                        };
                        assert_eq!(error.kind(), expected);
                        assert!(release.send(Ok(())).is_err());
                        session.close();
                        control.settle_client_query(
                            &registration,
                            ClientQueryConclusion::Finished,
                            ClientQueryTime::now(),
                        );
                        continue;
                    }
                }
                let error = execute.await.err().expect("permission or syntax failure");
                assert_eq!(error.kind(), expected, "{case} {error:?}");
                assert!(admission.current().is_none());
                assert_eq!(workload.admission.snapshot().admitted_queries, 0);
                assert_eq!(workload.admission.snapshot().queued_queries, 0);
                session.close();
                control.settle_client_query(
                    &registration,
                    ClientQueryConclusion::Finished,
                    ClientQueryTime::now(),
                );
            }
        },
    )
    .await;
}

#[cfg(test)]
#[tokio::test]
async fn sql_kill_authorizes_the_evaluated_owner_and_never_overrides_the_first_cancellation() {
    use novarocks_access_control::{AccessError, CatalogAction, SystemAction};
    use novarocks_access_control_testkit::{Call, TestPolicy};
    use novarocks_query::{
        identity::StatementIdentity,
        query_control::{ClientQueryConclusion, ClientQueryTime, ManagementCancellationRequest},
        session::StatementSessionRequest,
    };
    let mut observations = Vec::new();
    crate::server::with_statement_service(
        Default::default(),
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        async |mut service, workload, request| {
            service.set_test_topology(super::tests::ready_statement_topology());
            let control = service.query_control();
            let procedure = Call::Catalog(
                "system".into(),
                CatalogAction::ExecuteProcedure {
                    schema: "runtime".into(),
                    procedure: "kill_query".into(),
                },
            );
            let kill = Call::System(SystemAction::KillQueryOwnedBy("alice".into()));
            for case in [
                "procedure",
                "deny",
                "offline",
                "cancel",
                "deadline",
                "first",
                "success",
            ] {
                let policy = Arc::new(TestPolicy::default());
                let target = control
                    .register_client_query(
                        control.mint_client_query_id(),
                        StatementIdentity::declared("alice").unwrap(),
                        None,
                        None,
                        ClientQueryTime::now(),
                    )
                    .unwrap();
                let (id, identity, mut value) = request(control, "operator").into_parts();
                if case == "deadline" {
                    value = novarocks_query::session_value::SessionValue::try_new(
                        None,
                        None,
                        vec![("query_max_run_time".into(), "2s".into())],
                        None,
                        novarocks_result_types::ClientPresentationFamily::TrinoJson(
                            novarocks_result_types::TrinoJsonFacts::default(),
                        ),
                    )
                    .unwrap();
                }
                let input = StatementSessionRequest::new(id, identity, value, policy.clone());
                let session = service.open_coordinator_statement_session(input).unwrap();
                // The service fixture installs identity only. Literal arguments
                // still pass through the command's required constant evaluator.
                let sql = format!(
                    "CALL system.runtime.kill_query('{}', 'original')",
                    target.id()
                );
                let (entered, mut release) = policy.suspend(if case == "procedure" {
                    procedure.clone()
                } else {
                    kill.clone()
                });
                let execute = session.execute_statement(&sql);
                tokio::pin!(execute);
                let early = tokio::select! {
                    entered = entered => { entered.unwrap(); None },
                    result = &mut execute => Some(result),
                };
                let admitted = workload.admission.snapshot().admitted_queries;
                let premature = control.client_query_cancellation(&target).is_some();
                let mut first = None;
                let entered = early.is_none();
                let command = if let Some(output) = early {
                    output
                } else {
                    match case {
                        "procedure" | "deny" => release
                            .send(Err(AccessError::Denied("denied".into())))
                            .unwrap(),
                        "offline" => release
                            .send(Err(AccessError::SourceUnavailable("offline".into())))
                            .unwrap(),
                        "cancel" => {
                            session.cancel_current(QueryCancellationReason::ClientCancelRequested);
                            release.closed().await;
                        }
                        "deadline" => {
                            // This host also uses std::time deadlines during shutdown.
                            // Let the original statement deadline cancel the policy wait.
                            release.closed().await;
                        }
                        "first" => {
                            let checked = control
                                .authorize_query_cancellation(
                                    session.access(),
                                    target.id().as_str(),
                                    ManagementCancellationRequest::Cancel {
                                        user: "operator".into(),
                                    },
                                    ClientQueryTime::now(),
                                )
                                .await
                                .unwrap();
                            first = control
                                .cancel_authorized_query(checked, ClientQueryTime::now())
                                .unwrap();
                            release.send(Ok(())).unwrap();
                        }
                        _ => release.send(Ok(())).unwrap(),
                    }
                    execute.await
                };
                let result = match command {
                    Err(error) => Err(error),
                    Ok(output) => {
                        let (result, terminal) = output.into_parts();
                        let decision = match result {
                            StatementResult::GovernedCompletion(done) => {
                                let (_, mut owner) = done.into_parts();
                                let _ = owner.seal_success_visibility();
                                let _ = owner.complete();
                                Ok(())
                            }
                            StatementResult::GovernedError(failed) => {
                                let (error, mut owner) = failed.into_parts();
                                let _ = owner.fail();
                                Err(error)
                            }
                            _ => Err(internal_error("Unexpected SQL kill result")),
                        };
                        terminal.complete();
                        decision
                    }
                };
                session.close();
                let outcome = control.settle_client_query(
                    &target,
                    ClientQueryConclusion::Finished,
                    ClientQueryTime::now(),
                );
                let calls = policy
                    .calls()
                    .into_iter()
                    .map(|(_, call)| call)
                    .collect::<Vec<_>>();
                observations.push((
                    case,
                    entered,
                    admitted,
                    premature,
                    calls.contains(&procedure),
                    calls.contains(&kill),
                    first,
                    result,
                    outcome,
                ));
            }
        },
    )
    .await;
    // A failed assertion must not unwind past the role host before its
    // command terminals, products, and control pollers have closed.
    for (case, entered, admitted, premature, procedure, kill, first, result, outcome) in
        observations
    {
        assert!(entered, "Command escaped {case} authorization: {result:?}");
        assert_eq!(admitted, 1, "{case}");
        assert!(!premature, "{case}");
        assert!(procedure, "{case}");
        assert_eq!(kill, case != "procedure", "{case}");
        if case == "success" {
            result.unwrap();
            let Some(ClientQueryConclusion::ManagementCancellation(receipt)) = outcome else {
                panic!("a successful kill needs its own receipt")
            };
            assert_eq!(receipt.user(), "operator");
            assert_eq!(receipt.message(), Some("original"));
            continue;
        }
        let error = result.expect_err("only a winning SQL cancellation may succeed");
        match case {
            "procedure" => assert_eq!(error.kind(), QueryServiceErrorKind::PermissionDenied),
            "offline" => assert_eq!(error.kind(), QueryServiceErrorKind::Unavailable),
            "deny" => assert_eq!(
                error.user_error().unwrap().code().as_str(),
                "sql.admit.kill_query_permission_denied"
            ),
            "first" => assert_eq!(
                error.user_error().unwrap().code().as_str(),
                "sql.admit.kill_query_target_not_running"
            ),
            "cancel" => assert_eq!(error.kind(), QueryServiceErrorKind::Interrupted),
            "deadline" => assert_eq!(error.kind(), QueryServiceErrorKind::Timeout),
            _ => unreachable!(),
        }
        if case == "first" {
            assert!(first.is_some());
            assert_eq!(
                outcome,
                first.map(ClientQueryConclusion::ManagementCancellation)
            );
        } else {
            assert_eq!(outcome, Some(ClientQueryConclusion::Finished));
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn only_executed_session_assignments_require_a_fresh_set_decision() {
    use novarocks_access_control::{AccessError, SystemAction};
    use novarocks_access_control_testkit::{Call, TestPolicy};
    use novarocks_query::{
        session::StatementSessionRequest,
        session_value::{PreparedStatementDefinition, PreparedStatementSnapshot},
    };
    crate::server::with_statement_service(
        Default::default(),
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        async |mut service, workload, request| {
            service.set_test_topology(super::tests::ready_statement_topology());
            let definition = "WITH SESSION novarocks_pipeline_dop = 2 SELECT 1";
            let snapshot = PreparedStatementSnapshot::new(vec![(
                "p".into(),
                PreparedStatementDefinition::new(Arc::from(definition)),
            )])
            .unwrap();
            for (source, requires_set) in [
                (
                    "PREPARE q FROM WITH SESSION novarocks_pipeline_dop = 2 SELECT 1",
                    false,
                ),
                ("RESET SESSION novarocks_pipeline_dop", false),
                ("SET SESSION novarocks_pipeline_dop = 2", true),
                (definition, true),
                ("EXECUTE p", true),
                (
                    "EXECUTE IMMEDIATE 'WITH SESSION novarocks_pipeline_dop = 2 SELECT 1'",
                    true,
                ),
                ("DESCRIBE INPUT p", true),
                ("DESCRIBE OUTPUT p", true),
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
                    policy.clone(),
                );
                let session = service.open_coordinator_statement_session(input).unwrap();
                let outcome = session.execute_statement(source).await;
                let calls = policy.calls();
                assert_eq!(
                    calls
                        .iter()
                        .filter(|(_, call)| *call
                            == Call::System(SystemAction::SetSystemSessionProperty(
                                "novarocks_pipeline_dop".into()
                            )))
                        .count(),
                    usize::from(requires_set),
                    "{source}: {calls:?}"
                );
                match outcome {
                    Err(error) => {
                        assert!(requires_set);
                        assert_eq!(
                            error.kind(),
                            QueryServiceErrorKind::PermissionDenied,
                            "{source} {error:?}"
                        );
                    }
                    Ok(result) => {
                        let (result, terminal) = result.into_parts();
                        match result {
                            StatementResult::GovernedCompletion(completion) => {
                                assert!(!requires_set, "{source}");
                                let (_, mut owner) = completion.into_parts();
                                let _ = owner.seal_success_visibility();
                                let _ = owner.complete();
                            }
                            StatementResult::GovernedError(failed) => {
                                let (error, mut owner) = failed.into_parts();
                                assert!(requires_set, "{source} {error:?}");
                                assert_eq!(
                                    error.kind(),
                                    QueryServiceErrorKind::PermissionDenied,
                                    "{source} {error:?}"
                                );
                                let _ = owner.fail();
                            }
                            _ => panic!("unexpected result for {source}"),
                        }
                        terminal.complete();
                    }
                }
                assert!(
                    session
                        .session_state()
                        .property_inputs()
                        .raw_system_value("novarocks_pipeline_dop")
                        .is_none()
                );
                session.close();
                assert_eq!(workload.admission.snapshot().admitted_queries, 0);
            }
        },
    )
    .await;
}
