// SPDX-License-Identifier: Apache-2.0

//! Inspect the target probe decision and the individual authorization calls
//! before a LIKE source is projected or the target mutation is submitted.

use super::*;
use novarocks_access_control::{AccessError, AccessSubject, CatalogAction as Action, Names};
use novarocks_access_control_testkit::{Call, TestPolicy};
use novarocks_sql_parser::ast;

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
    assert!(!should_create(sql, &create, &target, true).unwrap());
    assert!(should_create(sql, &create, &target, false).unwrap());
    let source = identity("lake", "s");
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
        "lake".into(),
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
    let show = Call::Catalog(
        "lake".into(),
        Action::ShowCreateTable(TableName::new("db", "s")),
    );
    for (include, denied, expected) in [
        (false, Some(read.clone()), vec![read.clone()]),
        (
            false,
            Some(create.clone()),
            vec![read.clone(), create.clone()],
        ),
        (false, None, vec![read.clone(), create.clone()]),
        (true, Some(read.clone()), vec![read.clone()]),
        (true, Some(show.clone()), vec![read.clone(), show.clone()]),
        (true, None, vec![read, show, create]),
    ] {
        let recorder = Arc::new(TestPolicy::default());
        let access = StatementAccess {
            subject: AccessSubject::new("alice", vec!["writers".into()]).unwrap(),
            policy: recorder.clone(),
        };
        let should_fail = denied.is_some();
        recorder.decide(move |_, call| {
            if Some(call) == denied.as_ref() {
                Err(AccessError::Denied("LIKE denied".into()))
            } else {
                Ok(())
            }
        });
        let result = async {
            authorize_like(&access, &source, &schema, include).await?;
            authorize_create(&access, &target).await
        }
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
