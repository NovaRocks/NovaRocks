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
