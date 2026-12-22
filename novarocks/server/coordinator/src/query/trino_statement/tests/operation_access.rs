// SPDX-License-Identifier: Apache-2.0

use super::super::operation_access::CommandAccess;
use super::*;
use novarocks_access_control::{CatalogAction as Action, Names};
use novarocks_query::sql::trino_admission::admit_trino_statement;

async fn check(access: &StatementAccess, sql: &str) -> Result<(), QueryServiceError> {
    check_in_catalog(access, Some("lake"), sql).await
}

async fn check_in_catalog(
    access: &StatementAccess,
    catalog: Option<&str>,
    sql: &str,
) -> Result<(), QueryServiceError> {
    let context = CommandAccess {
        access,
        catalog,
        database: "db",
    };
    let parsed = novarocks_sql_parser::parser::parse_statement(sql).unwrap();
    match admit_trino_statement(sql, parsed).unwrap() {
        TrinoStatementAction::Prepare(TrinoStatementPreparation::DropBranch(node)) => {
            let command = novarocks_query::sql::trino_table_command::lower_trino_drop_branch(&node);
            context
                .product(&ProductSqlCommand::Catalog(Box::new(command)))
                .await
        }
        TrinoStatementAction::Prepare(preparation) => context.preparation(sql, &preparation).await,
        TrinoStatementAction::Product(command) => context.product(&command).await,
        _ => panic!("expected a product or prepared command for {sql}"),
    }
}

#[tokio::test]
async fn each_declared_write_requires_its_own_target_permission() {
    let t = || TableName::new("db", "t");
    let insert = || Action::InsertIntoTable {
        table: t(),
        branch: None,
    };
    let delete = || Action::DeleteFromTable {
        table: t(),
        branch: None,
    };
    let update = || Action::UpdateTableColumns {
        table: t(),
        branch: None,
        columns: ["v".to_string()].into(),
    };
    for (sql, expected) in [
        ("INSERT INTO lake.db.t SELECT 1", vec![insert()]),
        ("DELETE FROM lake.db.t WHERE id=1", vec![delete()]),
        (
            "DELETE FROM lake.db.t @dev",
            vec![Action::DeleteFromTable {
                table: t(),
                branch: Some("dev".into()),
            }],
        ),
        (
            "DELETE FROM lake.db.t @dev WHERE id=1",
            vec![Action::DeleteFromTable {
                table: t(),
                branch: Some("dev".into()),
            }],
        ),
        ("UPDATE lake.db.t SET v=7 WHERE id=1", vec![update()]),
        (
            "MERGE INTO lake.db.t AS d USING lake.db.s AS s ON d.id=s.id WHEN MATCHED AND s.id=1 THEN UPDATE SET v=s.v WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT (id,v) VALUES (s.id,s.v)",
            vec![update(), delete(), insert()],
        ),
        (
            "CREATE TABLE lake.db.t AS SELECT 1 AS id",
            vec![Action::CreateTable(t())],
        ),
        (
            "ALTER MATERIALIZED VIEW lake.db.t RENAME TO t2",
            vec![Action::RenameMaterializedView {
                from: t(),
                to: TableName::new("db", "t2"),
            }],
        ),
        ("TRUNCATE TABLE lake.db.t", vec![Action::TruncateTable(t())]),
        (
            "DROP TABLE IF EXISTS lake.db.t",
            vec![Action::DropTable(t())],
        ),
        (
            "CREATE SCHEMA IF NOT EXISTS lake.db",
            vec![Action::CreateSchema("db".into())],
        ),
        (
            "CREATE VIEW lake.db.t AS SELECT 1 AS c",
            vec![Action::CreateView(t())],
        ),
        ("DROP VIEW IF EXISTS lake.db.t", vec![Action::DropView(t())]),
        (
            "SHOW CREATE TABLE lake.db.t",
            vec![Action::ShowCreateTable(t())],
        ),
        (
            "SHOW CREATE VIEW lake.db.t",
            vec![Action::ShowCreateTable(t())],
        ),
        (
            "SHOW CREATE MATERIALIZED VIEW lake.db.t",
            vec![Action::ShowCreateTable(t())],
        ),
        (
            "DROP MATERIALIZED VIEW IF EXISTS lake.db.t",
            vec![Action::DropMaterializedView(t())],
        ),
        (
            "REFRESH MATERIALIZED VIEW lake.db.t",
            vec![Action::RefreshMaterializedView(t())],
        ),
        (
            "CREATE BRANCH dev IN TABLE lake.db.t",
            vec![Action::CreateBranch {
                table: t(),
                branch: "dev".into(),
            }],
        ),
        (
            "DROP BRANCH IF EXISTS dev IN TABLE lake.db.t",
            vec![Action::DropBranch {
                table: t(),
                branch: "dev".into(),
            }],
        ),
    ] {
        let expected: Vec<_> = expected
            .into_iter()
            .map(|action| Call::Catalog("lake".into(), action))
            .collect();
        let (recorder, access) = policy();
        check(&access, sql).await.unwrap();
        let calls: Vec<_> = recorder
            .calls()
            .into_iter()
            .map(|(subject, call)| {
                assert_eq!(subject, access.subject);
                call
            })
            .collect();
        assert_eq!(calls, expected, "{sql}");
        for (index, deny) in expected.iter().cloned().enumerate() {
            let (recorder, access) = policy();
            recorder.decide(move |_, call| {
                if *call == deny {
                    Err(AccessError::Denied("denied write".into()))
                } else {
                    Ok(())
                }
            });
            let error = check(&access, sql).await.unwrap_err();
            assert_eq!(
                error.kind(),
                QueryServiceErrorKind::PermissionDenied,
                "{sql}"
            );
            assert_eq!(recorder.calls().len(), index + 1, "{sql}");
        }
    }
}

#[tokio::test]
async fn mv_authorization_preserves_target_resolution_errors() {
    let (recorder, access) = policy();
    let error = check_in_catalog(
        &access,
        None,
        "CREATE MATERIALIZED VIEW t AS SELECT 1 AS id",
    )
    .await
    .unwrap_err();
    assert_eq!(error.kind(), QueryServiceErrorKind::InvalidValue);
    assert!(
        error
            .message()
            .contains("requires current Iceberg catalog context")
    );

    let error = check(
        &access,
        "ALTER MATERIALIZED VIEW lake.db.t RENAME TO other.db.t",
    )
    .await
    .unwrap_err();
    assert_eq!(error.kind(), QueryServiceErrorKind::Unsupported);
    assert_eq!(
        error.message(),
        "Materialized View rename across catalogs is not supported"
    );
    assert!(recorder.calls().is_empty());
}

#[tokio::test]
async fn create_branch_from_remains_an_unsupported_capability() {
    let (recorder, access) = policy();
    let error = check(&access, "CREATE BRANCH dev IN TABLE lake.db.t FROM work")
        .await
        .unwrap_err();
    assert_eq!(
        error.user_error().unwrap().code().as_str(),
        "sql.admit.unsupported_statement"
    );
    assert!(recorder.calls().is_empty());
}

#[tokio::test]
async fn like_checks_every_observed_source_column_before_target_creation() {
    use arrow::datatypes::{DataType, Field, Schema};
    use novarocks_connector_types::{
        CONNECTOR_FIELD_HIDDEN_FROM_SQL, CatalogName, ConnectorTableIdentity,
    };
    let identity = |catalog: &str, table: &str| ConnectorTableIdentity {
        catalog_name: CatalogName::parse(catalog).unwrap(),
        namespace: "db".into(),
        table: table.into(),
    };
    let target = identity("lake", "t");
    let sql = "CREATE TABLE IF NOT EXISTS lake.db.t (LIKE source.db.s)";
    let ast::TrinoStatement::CreateTable(create) =
        novarocks_sql_parser::parser::parse_statement(sql).unwrap()
    else {
        panic!("CREATE TABLE LIKE")
    };
    assert!(
        !crate::query::table_create_action::should_create(sql, &create, &target, true).unwrap()
    );
    assert!(
        crate::query::table_create_action::should_create(sql, &create, &target, false).unwrap()
    );
    let source = identity("source", "s");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("_file", DataType::Utf8, false).with_metadata(std::collections::HashMap::from(
            [(
                CONNECTOR_FIELD_HIDDEN_FROM_SQL.to_owned(),
                "true".to_owned(),
            )],
        )),
    ]);
    let names: Names = ["id".into(), "_file".into()].into();
    let read = Call::Catalog(
        "source".into(),
        Action::SelectFromColumns {
            table: TableName::new("db", "s"),
            branch: None,
            columns: names,
        },
    );
    let create = Call::Catalog(
        "lake".into(),
        Action::CreateTable(TableName::new("db", "t")),
    );
    for (denied, expected) in [
        (Some(read.clone()), vec![read.clone()]),
        (Some(create.clone()), vec![read.clone(), create.clone()]),
        (None, vec![read, create]),
    ] {
        let (recorder, access) = policy();
        let should_fail = denied.is_some();
        recorder.decide(move |_, call| {
            if Some(call) == denied.as_ref() {
                Err(AccessError::Denied("LIKE denied".into()))
            } else {
                Ok(())
            }
        });
        let result = crate::query::table_create_action::authorize_create(
            &access,
            &target,
            Some((&source, &schema)),
        )
        .await;
        assert_eq!(result.is_err(), should_fail);
        assert_eq!(
            recorder
                .calls()
                .into_iter()
                .map(|(_, call)| call)
                .collect::<Vec<_>>(),
            expected
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn view_observation_precedes_transfer_and_existence_skips_analysis() {
    let (policy, _) = policy();
    let host = control(policy.clone());
    crate::server::with_statement_service_and_control(
        Default::default(),
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        host.clone(),
        async |service, workload, _| {
            let run = async |sql: &str| {
                let session = service.open_coordinator_statement_session(request(&service, &host)).unwrap();
                let result = execute(&session, sql).await;
                session.close();
                workload.wait_until_no_root_responsibilities().await;
                result
            };
            run("CREATE VIEW src AS SELECT 1 AS x").await.unwrap();
            run("CREATE VIEW v AS SELECT x FROM src").await.unwrap();
            run("CREATE VIEW inv SECURITY INVOKER AS SELECT x FROM src").await.unwrap();
            policy.decide(|_, call| match call {
                Call::Catalog(_, Action::SetViewAuthorization { .. }) => Err(AccessError::Denied("transfer".into())),
                _ => Ok(()),
            });
            let transfers = || policy.calls().into_iter().filter(|(_, c)| matches!(c, Call::Catalog(_, Action::SetViewAuthorization {..}))).count();
            for sql in [
                "ALTER VIEW absent SET AUTHORIZATION ROLE r",
                "ALTER VIEW v SET AUTHORIZATION ROLE r",
                "ALTER VIEW v SET AUTHORIZATION USER \" \"",
            ] {
                assert!(run(sql).await.is_err(), "{sql}");
                assert_eq!(transfers(), 0);
            }
            for target in ["v", "inv"] {
                let err = run(&format!("ALTER VIEW {target} SET AUTHORIZATION USER Bob")).await.unwrap_err();
                assert!(err.user_error().unwrap().message().contains("transfer"), "{err:?}");
            }
            assert_eq!(transfers(), 2);
            run("CREATE VIEW IF NOT EXISTS v AS SELECT x FROM absent").await.unwrap();
            run("CREATE VIEW verified AS SELECT x FROM v").await.unwrap();
            // A denied transfer must have left v owned by alice, including
            // for the subsequent analysis of the original body.
            assert!(policy.calls().iter().any(|(subject, call)| {
                subject.user().as_ref() == "alice" && matches!(call, Call::Catalog(_, Action::SelectFromColumns { table, .. }) if table.table == "src")
            }));
            assert!(!policy.calls().iter().any(|(subject, _)| subject.user().as_ref() == "Bob"));
            policy.decide(|_, call| match call {
                Call::Catalog(_, Action::CreateView(_)) => Err(AccessError::Denied("create".into())),
                _ => Ok(()),
            });
            assert!(run("CREATE VIEW IF NOT EXISTS v AS SELECT 1 AS x").await.is_err());
        },
    ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn describe_explain_and_create_use_the_transferred_view_owner() {
    use novarocks_query::session_value::{PreparedStatementDefinition, PreparedStatementSnapshot};
    let (policy, _) = policy();
    let host = control(policy.clone());
    crate::server::with_statement_service_and_control(
        Default::default(),
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        host.clone(),
        async |mut service, workload, _| {
            service.topology = crate::query::tests::ready_statement_topology();
            let run = async |sql: &str| {
                let (id, identity, value) = request(&service, &host).into_parts();
                let prepared = PreparedStatementSnapshot::new(vec![(
                    "p".into(),
                    PreparedStatementDefinition::new("SELECT x FROM v".into()),
                )])
                .unwrap();
                let session = service
                    .open_coordinator_statement_session(StatementSessionRequest::new(
                        id,
                        identity,
                        value.with_prepared_statements(prepared),
                        host.access_control(),
                    ))
                    .unwrap();
                let result = execute(&session, sql).await;
                session.close();
                workload.wait_until_no_root_responsibilities().await;
                result
            };
            run("CREATE VIEW src SECURITY INVOKER AS SELECT 1 AS x")
                .await
                .unwrap();
            run("CREATE VIEW v AS SELECT x FROM src").await.unwrap();
            run("ALTER VIEW v SET AUTHORIZATION USER Bob")
                .await
                .unwrap();
            policy.decide(|subject, call| match call {
                Call::Catalog(_, Action::CreateViewWithSelectFromColumns { table, .. })
                    if table.table == "src" && subject.user().as_ref() == "Bob" =>
                {
                    Err(AccessError::Denied("Bob denied src".into()))
                }
                _ => Ok(()),
            });
            for sql in [
                "DESCRIBE INPUT p",
                "DESCRIBE OUTPUT p",
                "EXPLAIN (TYPE LOGICAL) SELECT x FROM v",
                "CREATE VIEW derived AS SELECT x FROM v",
            ] {
                let error = run(sql).await.unwrap_err();
                let user = error
                    .user_error()
                    .unwrap_or_else(|| panic!("{sql}: {error:?}"));
                assert_eq!(
                    user.code().as_str(),
                    "sql.analyze.permission_denied",
                    "{sql}: {user:?}"
                );
                assert!(
                    user.message()
                        .contains("View owner does not have sufficient privileges: Bob denied src"),
                    "{sql}: {user:?}"
                );
            }
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_view_on_the_command_thread_can_cancel_an_owner_lookup() {
    let policy = Arc::new(TestPolicy::default());
    let groups = Arc::new(novarocks_access_control_testkit::TestUserGroups::default());
    let host = Arc::new(
        novarocks_catalog::ConnectorControlHost::new()
            .with_user_groups(groups.clone())
            .with_system_policies(vec![policy], false)
            .unwrap(),
    );
    crate::server::with_statement_service_and_control(
        Default::default(),
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        host.clone(),
        async |service, workload, _| {
            let session = || {
                service
                    .open_coordinator_statement_session(request(&service, &host))
                    .unwrap()
            };
            let create = session();
            execute(&create, "CREATE VIEW src AS SELECT 1 AS x")
                .await
                .unwrap();
            create.close();
            workload.wait_until_no_root_responsibilities().await;
            let (started, entered) = tokio::sync::oneshot::channel();
            *groups.pending.lock().unwrap() = Some(started);
            let pending = session();
            let work = execute(&pending, "CREATE VIEW dst AS SELECT x FROM src");
            tokio::pin!(work);
            tokio::select! {
                entry = entered => entry.unwrap(),
                result = &mut work => panic!("escaped group lookup: {result:?}"),
            }
            pending.cancel_current(QueryCancellationReason::ClientCancelRequested);
            assert!(work.await.is_err());
            pending.close();
            workload.wait_until_no_root_responsibilities().await;
            let retry = session();
            execute(&retry, "CREATE VIEW dst AS SELECT x FROM src")
                .await
                .unwrap();
            retry.close();
            workload.wait_until_no_root_responsibilities().await;
            assert_eq!(*groups.calls.lock().unwrap(), ["alice", "alice"]);
        },
    )
    .await;
}
