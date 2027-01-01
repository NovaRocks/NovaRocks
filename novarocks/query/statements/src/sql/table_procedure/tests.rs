// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

mod optimize;

use super::super::property_evaluation::DdlPropertyConstantError;
use super::*;
use novarocks_constant_types::ConstantValue;
use novarocks_sql::compiler::{RequiredConstantTarget, SqlCompileControl};
use novarocks_sql_parser::parser::parse_expression;

struct UnreachedEvaluation;
impl DdlPropertyConstantPort for UnreachedEvaluation {
    fn evaluate(
        &mut self,
        _: &Expr,
        _: RequiredConstantTarget,
    ) -> Result<ConstantValue, DdlPropertyConstantError> {
        panic!("argument shape must be refused before evaluating its value")
    }
}

#[test]
fn rebuild_is_not_a_table_procedure() {
    use novarocks_sql_parser::ast::TrinoStatement;
    use novarocks_sql_parser::parser::parse_statement;

    let TrinoStatement::TableExecute(table) =
        parse_statement("ALTER TABLE ice.db.t EXECUTE rebuild").unwrap()
    else {
        panic!("table procedure syntax");
    };
    assert!(declared_table_procedure_kind(&table.procedure_name).is_none());
}

#[test]
fn table_procedure_argument_shape_preserves_pin_error_identities() {
    let connector = ConnectorName::parse("iceberg").unwrap();
    for (sql, expected) in [
        (
            "expire_snapshots(1, retain_last => 2)",
            "sql.admit.invalid_table_procedure_arguments",
        ),
        (
            "optimize_manifests(1)",
            "sql.admit.invalid_table_procedure_arguments",
        ),
        (
            "expire_snapshots(retain_last => 1, RETAIN_LAST => 2)",
            "sql.admit.duplicate_table_procedure_argument",
        ),
        (
            "expire_snapshots(unknown => 1)",
            "sql.admit.invalid_table_procedure_argument",
        ),
    ] {
        // These are real shared CallArgument nodes from the Trino parser.
        // The statement-level TableExecute producer is a separate consumer.
        let Expr::FunctionCall(call) = parse_expression(sql).unwrap() else {
            panic!("procedure argument syntax")
        };
        let procedure =
            resolve_table_procedure(&connector, call.name.parts.last().unwrap()).unwrap();
        let args = call
            .arguments
            .iter()
            .map(TableProcedureInputArgument::from)
            .collect::<Vec<_>>();
        let error = bind_arguments(
            procedure,
            &args,
            TableProcedureBindingSource {
                sql,
                catalog: "iceberg",
                statement_span: call.span,
            },
            &mut UnreachedEvaluation,
            &SqlCompileControl::unbounded(),
        )
        .unwrap_err();
        let user = error.user_error().unwrap();
        assert_eq!(user.code().as_str(), expected, "{sql}");
        assert!(user.location().is_some());
    }
    let Expr::Identifier(name) = parse_expression("missing_procedure").unwrap() else {
        panic!("real procedure identifier");
    };
    let error = resolve_table_procedure(&connector, &name).unwrap_err();
    let user = error.user_error().unwrap();
    assert_eq!(user.code().as_str(), "sql.admit.table_procedure_not_found");
    assert!(user.location().is_none());
}

#[test]
fn equality_delete_resolution_matches_the_build_profile() {
    let connector = ConnectorName::parse("iceberg").unwrap();
    let Expr::Identifier(name) = parse_expression("add_equality_delete").unwrap() else {
        panic!("real procedure name");
    };
    let result = resolve_table_procedure(&connector, &name);
    #[cfg(novarocks_dev_controls)]
    assert!(result.unwrap().dev_only());
    #[cfg(not(novarocks_dev_controls))]
    assert_eq!(
        result.unwrap_err().user_error().unwrap().code().as_str(),
        "sql.admit.table_procedure_not_found"
    );
}

#[test]
fn materialized_view_execute_limits_applicability_and_preserves_argument_errors() {
    use crate::sql::trino_table_command::bind_trino_materialized_view_execute;
    use novarocks_sql_parser::{ast::TrinoStatement, parser::parse_statement};

    let connector = ConnectorName::parse("iceberg").unwrap();
    let unsupported = "sql.admit.unsupported_statement";
    for (tail, expected) in [
        ("rebuild", "sql.admit.table_procedure_not_found"),
        ("add_files(location => 'x')", unsupported),
        ("create_tag", unsupported),
        ("optimize WHERE a = 1", unsupported),
        ("optimize_manifests WHERE a = 1", unsupported),
        ("expire_snapshots WHERE a = 1", unsupported),
        ("remove_orphan_files WHERE a = 1", unsupported),
        (
            "optimize_manifests(1)",
            "sql.admit.invalid_table_procedure_arguments",
        ),
        (
            "expire_snapshots('7d', retain_last => 3)",
            "sql.admit.invalid_table_procedure_arguments",
        ),
        (
            "expire_snapshots(retain_last => 1, RETAIN_LAST => 2)",
            "sql.admit.duplicate_table_procedure_argument",
        ),
        (
            "remove_orphan_files(unknown => 1)",
            "sql.admit.invalid_table_procedure_argument",
        ),
    ] {
        let source = format!("ALTER MATERIALIZED VIEW lake.ns.v EXECUTE {tail}");
        let TrinoStatement::MaterializedViewExecute(statement) = parse_statement(&source).unwrap()
        else {
            panic!("expected a materialized view procedure");
        };
        let error = bind_trino_materialized_view_execute(
            &source,
            &statement,
            &connector,
            &mut UnreachedEvaluation,
            "lake",
            &SqlCompileControl::unbounded(),
        )
        .unwrap_err();
        let user = error.user_error().unwrap();
        assert_eq!(user.code().as_str(), expected, "{source}");
        assert_eq!(user.location().is_some(), tail != "rebuild", "{source}");
    }
}

#[tokio::test]
async fn add_files_checks_procedure_select_and_insert_on_the_same_target() {
    use crate::service::operation_access::CommandAccess;
    use crate::session_error::QueryServiceErrorKind;
    use crate::sql::trino_admission::TrinoStatementPreparation as Prep;
    use novarocks_access_control::{
        AccessError, AccessSubject, CatalogAction, StatementAccess, TableName,
    };
    use novarocks_access_control_testkit::{Call, TestPolicy};
    use novarocks_sql_parser::{ast::TrinoStatement, parser::parse_statement};
    use std::sync::Arc;

    let sql = "ALTER TABLE lake.sales.orders EXECUTE add_files(location => 's3://bucket/source', format => 'PARQUET')";
    let TrinoStatement::TableExecute(node) = parse_statement(sql).unwrap() else {
        panic!("table procedure syntax");
    };
    let command = Prep::TableExecute(node);
    let subject = AccessSubject::new("alice", vec!["writers".into()]).unwrap();
    let table = TableName::new("sales", "orders");
    let checks = [
        CatalogAction::ExecuteTableProcedure {
            table: table.clone(),
            procedure: "add_files".into(),
        },
        CatalogAction::SelectFromColumns {
            table: table.clone(),
            branch: None,
            columns: Default::default(),
        },
        CatalogAction::InsertIntoTable {
            table,
            branch: None,
        },
    ]
    .map(|action| (subject.clone(), Call::Catalog("lake".into(), action)));
    for denied in 0..=checks.len() {
        let policy = Arc::new(TestPolicy::default());
        if let Some((_, rejected)) = checks.get(denied).cloned() {
            policy.decide(move |_, call| {
                if *call == rejected {
                    Err(AccessError::Denied("denied operation".into()))
                } else {
                    Ok(())
                }
            });
        }
        let access = StatementAccess {
            subject: subject.clone(),
            policy: policy.clone(),
        };
        let result = CommandAccess {
            access: &access,
            catalog: Some("other"),
            database: "default",
        }
        .preparation(sql, &command)
        .await;
        if denied < checks.len() {
            assert_eq!(
                result.unwrap_err().kind(),
                QueryServiceErrorKind::PermissionDenied
            );
            assert_eq!(policy.calls(), checks[..=denied]);
        } else {
            result.unwrap();
            assert_eq!(policy.calls(), checks);
        }
    }
}
