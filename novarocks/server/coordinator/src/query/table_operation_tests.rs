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

use crate::catalog_application::command::IcebergTableMutation;
use novarocks_catalog::table_procedure::{project_property_unsets, project_schema_change};
use novarocks_connector_types::{ConnectorMaintenanceDuration, ConnectorPropertyChange};
use novarocks_query::{
    session_error::QueryServiceError,
    sql::{
        property_evaluation::DdlPropertyConstantPort,
        table_operation::{TableOperation, route},
        trino_table_command::bind_trino_table_execute,
    },
};
use novarocks_sql_parser::Span;
use novarocks_table_maintenance::execution::command::table_execute::{
    BoundMaintenanceProcedure, project_maintenance,
};
use std::time::SystemTime;

use novarocks_connector_api::connector::ConnectorExpireSnapshotsExecute;
use novarocks_connector_types::ConnectorMaintenanceRetention;
use novarocks_query::sql::{
    table_procedure::TableProcedureKind, trino_table_command::bind_trino_materialized_view_execute,
};
use novarocks_table_maintenance::statement::result::MaintenanceReportShape;

use novarocks_connector_types::{ConnectorColumnPosition, ConnectorSchemaChange};
use std::{sync::Arc, time::Duration};

use arrow::{
    array::{
        Array, ArrayData, BooleanArray, Int32Array, Int64Array, ListBuilder, StringArray,
        StringBuilder,
    },
    datatypes::{DataType, Field},
};
use novarocks_connector_types::ConnectorColumnPath;
use novarocks_connector_types::ConnectorName;
use novarocks_functions::{ConstantPool, ConstantValue};
use novarocks_query::sql::property_evaluation::DdlPropertyConstantError;
use novarocks_scalar_types::{CompilePhase, FunctionValueType};
use novarocks_sql::compiler::{RequiredConstantTarget, SqlCompileControl};
use novarocks_sql_parser::{
    ast::{Expr, LiteralKind, TrinoStatement},
    parser::parse_statement,
};

struct LiteralValues;
impl DdlPropertyConstantPort for LiteralValues {
    fn evaluate(
        &mut self,
        expression: &Expr,
        target: RequiredConstantTarget,
    ) -> Result<ConstantValue, DdlPropertyConstantError> {
        let data: ArrayData = match expression {
            Expr::Literal(literal) => match (target, &literal.kind) {
                (RequiredConstantTarget::Varchar, LiteralKind::Null) => {
                    StringArray::from(vec![None::<&str>]).to_data()
                }
                (RequiredConstantTarget::Varchar, LiteralKind::String(text)) => {
                    StringArray::from(vec![text.as_str()]).to_data()
                }
                (RequiredConstantTarget::Integer, LiteralKind::Long { parsed_value, .. }) => {
                    Int32Array::from(vec![i32::try_from(*parsed_value).unwrap()]).to_data()
                }
                (RequiredConstantTarget::Bigint, LiteralKind::Long { parsed_value, .. }) => {
                    Int64Array::from(vec![*parsed_value]).to_data()
                }
                (RequiredConstantTarget::Boolean, LiteralKind::Boolean(value)) => {
                    BooleanArray::from(vec![*value]).to_data()
                }
                _ => panic!("unexpected required-constant target"),
            },
            Expr::Array(array) if target == RequiredConstantTarget::ArrayVarchar => {
                let mut builder = ListBuilder::new(StringBuilder::new());
                for element in &array.values {
                    let Expr::Literal(literal) = element else {
                        panic!("expected literal array element");
                    };
                    match &literal.kind {
                        LiteralKind::String(value) => builder.values().append_value(value),
                        LiteralKind::Null => builder.values().append_null(),
                        _ => panic!("expected optional string literal"),
                    }
                }
                builder.append(true);
                builder.finish().to_data()
            }
            _ => panic!("the test port only supplies checked literal values"),
        };
        let data_type: DataType = data.data_type().clone();
        let nullable = data.null_count() != 0;
        let pool = ConstantPool::try_new(
            Arc::new(Field::new("argument", data_type.clone(), nullable)),
            FunctionValueType::new(data_type, nullable),
            data,
            crate::application::test_constant_policy(),
            CompilePhase::Validate,
            &SqlCompileControl::unbounded(),
        )
        .unwrap();
        Ok(pool.value(0).unwrap())
    }
}

fn project_at(
    source: &str,
    statement_started_at: SystemTime,
) -> Result<Projection, QueryServiceError> {
    let TrinoStatement::TableExecute(statement) = parse_statement(source).unwrap() else {
        panic!("expected a table procedure");
    };
    let control = SqlCompileControl::unbounded();
    let bound = bind_trino_table_execute(
        source,
        &statement,
        &ConnectorName::parse("iceberg").unwrap(),
        &mut LiteralValues,
        "lake",
        &control,
    )?;
    match route(bound) {
        TableOperation::Maintenance(bound) => project_maintenance(
            source,
            statement.span,
            bound,
            statement_started_at,
            &control,
            |_| Ok(None),
        )
        .map(Projection::Maintenance),
        TableOperation::Schema(bound) => project_schema_change(source, statement.span, bound)
            .map(IcebergTableMutation::Schema)
            .map(Projection::CatalogMutation),
        TableOperation::UnsetProperties(bound) => project_property_unsets(
            source,
            statement.span,
            bound,
            &control,
            novarocks_iceberg::table_properties::extra_property_unsets,
        )
        .map(IcebergTableMutation::UnsetProperties)
        .map(Projection::CatalogMutation),
        _ => panic!("expected a schema or maintenance projection"),
    }
}
#[derive(Debug, PartialEq)]
enum Projection {
    Maintenance(BoundMaintenanceProcedure),
    CatalogMutation(IcebergTableMutation),
}
fn project(source: &str) -> Result<Projection, QueryServiceError> {
    project_at(
        source,
        SystemTime::UNIX_EPOCH + Duration::from_millis(800_000_123),
    )
}

#[cfg(novarocks_dev_controls)]
#[test]
fn development_equality_procedure_keeps_original_rows_for_the_typed_sink() {
    use crate::query_execution::dml::delete::equality::{
        PreparedEqualityDelete, assertions::assert_prepared_equality_delete_sink,
    };

    let sql = "ALTER TABLE t EXECUTE add_equality_delete(columns => ARRAY['key'], rows => ARRAY[ROW(9007199254740993.125), ROW(-9007199254740993.125)])";
    let TrinoStatement::TableExecute(statement) = parse_statement(sql).unwrap() else {
        panic!("expected the equality-delete table procedure");
    };
    let statement = Arc::new(statement);
    let control = SqlCompileControl::unbounded();
    let bind = |connector: &ConnectorName| {
        bind_trino_table_execute(
            sql,
            &statement,
            connector,
            &mut LiteralValues,
            "lake",
            &control,
        )
    };
    let bound = bind(&ConnectorName::parse("iceberg").unwrap()).unwrap();
    let prepared = PreparedEqualityDelete::from_bound(sql, &statement, bound, &control).unwrap();
    assert_prepared_equality_delete_sink(sql, &statement, &prepared);

    let error = bind(&ConnectorName::parse("paimon").unwrap()).unwrap_err();
    assert_eq!(
        error.user_error().unwrap().code().as_str(),
        "sql.admit.table_procedure_not_found",
    );
}

#[test]
fn schema_procedures_preserve_nested_paths_and_reference_leaf() {
    let path = ConnectorColumnPath {
        segments: vec![Arc::from("address"), Arc::from("zip")],
    };
    let schema = |change| Projection::CatalogMutation(IcebergTableMutation::Schema(change));
    assert_eq!(
        project("ALTER TABLE lake.ns.t EXECUTE move_column(column => 'Address.Zip', position => 'BEFORE', reference => 'Address.Street')").unwrap(),
        schema(ConnectorSchemaChange::ReorderColumn {
            path: path.clone(),
            position: ConnectorColumnPosition::Before {
                column: Arc::from("street"),
            },
        }),
    );
    assert_eq!(
        project("ALTER TABLE lake.ns.t EXECUTE move_column('address.zip', 'FIRST')").unwrap(),
        schema(ConnectorSchemaChange::ReorderColumn {
            path: path.clone(),
            position: ConnectorColumnPosition::First,
        }),
    );
    assert_eq!(
        project("ALTER TABLE lake.ns.t EXECUTE set_column_not_null('address.zip')").unwrap(),
        schema(ConnectorSchemaChange::SetColumnNullability {
            path,
            nullable: false,
        }),
    );
}

#[test]
fn schema_procedures_reject_incomplete_paths_and_reference_shapes() {
    for (source, message) in [
        (
            "ALTER TABLE t EXECUTE move_column('a', 'AFTER')",
            "require a reference column",
        ),
        (
            "ALTER TABLE t EXECUTE move_column('a', 'FIRST', 'b')",
            "does not take a reference",
        ),
        (
            "ALTER TABLE t EXECUTE set_column_not_null('a..b')",
            "empty segment",
        ),
    ] {
        let error = project(source).unwrap_err();
        assert!(error.to_string().contains(message), "{error}");
    }
}

#[test]
fn unset_property_procedure_keeps_connector_key_rules_and_default() {
    for (sql, if_exists) in [
        (
            "ALTER TABLE t EXECUTE unset_extra_properties(ARRAY['Custom.Key'])",
            false,
        ),
        (
            "ALTER TABLE t EXECUTE unset_extra_properties(keys => ARRAY['Custom.Key'], if_exists => true)",
            true,
        ),
    ] {
        assert_eq!(
            project(sql).unwrap(),
            Projection::CatalogMutation(IcebergTableMutation::UnsetProperties(vec![
                ConnectorPropertyChange::Unset {
                    key: Arc::from("custom.key"),
                    if_exists
                },
            ]))
        );
    }
    for (sql, message) in [
        (
            "ALTER TABLE t EXECUTE unset_extra_properties(ARRAY[])",
            "must not be empty",
        ),
        (
            "ALTER TABLE t EXECUTE unset_extra_properties(ARRAY[NULL])",
            "must not contain NULL",
        ),
        (
            "ALTER TABLE t EXECUTE unset_extra_properties(ARRAY['custom.key', 'CUSTOM.KEY'])",
            "duplicate normalized extra property",
        ),
        (
            "ALTER TABLE t EXECUTE unset_extra_properties(ARRAY['gc.enabled'], true)",
            "has a dedicated declared property",
        ),
    ] {
        let error = project(sql).unwrap_err();
        assert!(error.to_string().contains(message), "{error}");
        let diagnostic = error.user_error().unwrap();
        assert_eq!(
            diagnostic.code().as_str(),
            "sql.admit.invalid_table_procedure_argument",
        );
        assert!(diagnostic.location().is_some());
    }
}

#[test]
fn relative_procedures_use_one_supplied_statement_start() {
    assert_eq!(
        project("ALTER TABLE lake.ns.t EXECUTE optimize_manifests").unwrap(),
        Projection::Maintenance(BoundMaintenanceProcedure::RewriteManifests),
    );
    for (sql, cutoff, count, duration, clean) in [
        ("expire_snapshots", 195_200_123, None, "7d", false),
        (
            "expire_snapshots(retention_threshold => '7d')",
            195_200_123,
            None,
            "7d",
            false,
        ),
        (
            "expire_snapshots(retain_last => 2)",
            195_200_123,
            Some(2),
            "7d",
            false,
        ),
        (
            "expire_snapshots(retention_threshold => '0d', retain_last => 2, clean_expired_metadata => TRUE)",
            800_000_123,
            Some(2),
            "0d",
            true,
        ),
    ] {
        let source = format!("ALTER TABLE lake.ns.t EXECUTE {sql}");
        assert_eq!(
            project(&source).unwrap(),
            Projection::Maintenance(BoundMaintenanceProcedure::ExpireSnapshots {
                older_than_ms: cutoff,
                retain_last: count,
                inputs: ConnectorExpireSnapshotsExecute {
                    retention: ConnectorMaintenanceRetention {
                        requested: ConnectorMaintenanceDuration::parse(duration).unwrap(),
                        session_minimum: None,
                    },
                    clean_expired_metadata: clean,
                },
            }),
        );
    }
    for (sql, cutoff, duration) in [
        ("remove_orphan_files", 195_200_123, "7d"),
        (
            "remove_orphan_files(retention_threshold => '0.5ms')",
            800_000_122,
            "0.5ms",
        ),
    ] {
        let source = format!("ALTER TABLE lake.ns.t EXECUTE {sql}");
        assert_eq!(
            project(&source).unwrap(),
            Projection::Maintenance(BoundMaintenanceProcedure::RemoveOrphanFiles {
                older_than_ms: cutoff,
                retention: ConnectorMaintenanceRetention {
                    requested: ConnectorMaintenanceDuration::parse(duration).unwrap(),
                    session_minimum: None,
                },
            }),
        );
    }
}

#[test]
fn bad_retention_is_reported_at_its_argument_before_a_later_bad_retain_count() {
    let source = "ALTER TABLE t EXECUTE expire_snapshots(retention_threshold => 'one day', retain_last => 0)";
    let error = project(source).unwrap_err();
    let user = error.user_error().unwrap();
    assert_eq!(
        user.code().as_str(),
        "sql.admit.invalid_table_procedure_argument"
    );
    assert!(user.message().contains("retention_threshold duration"));
    let start = source.find("retention_threshold").unwrap();
    let end = source.find(',').unwrap();
    assert_eq!(
        user.location(),
        Some(&Span::new(start, end).to_user_error_location(source))
    );
}

#[test]
fn relative_procedures_keep_typed_argument_errors_and_original_cutoff_limits() {
    let start = SystemTime::UNIX_EPOCH + Duration::from_millis(7);
    assert_eq!(
        project_at(
            "ALTER TABLE t EXECUTE expire_snapshots(retention_threshold => '7ms')",
            start
        )
        .unwrap(),
        Projection::Maintenance(BoundMaintenanceProcedure::ExpireSnapshots {
            older_than_ms: 0,
            retain_last: None,
            inputs: ConnectorExpireSnapshotsExecute {
                retention: ConnectorMaintenanceRetention {
                    requested: ConnectorMaintenanceDuration::parse("7ms").unwrap(),
                    session_minimum: None,
                },
                clean_expired_metadata: false,
            },
        }),
    );
    for source in [
        "ALTER TABLE t EXECUTE remove_orphan_files(retention_threshold => '7ms')",
        "ALTER TABLE t EXECUTE expire_snapshots(retention_threshold => '8ms')",
        "ALTER TABLE t EXECUTE expire_snapshots(retention_threshold => 'one day')",
        "ALTER TABLE t EXECUTE remove_orphan_files(retention_threshold => '1d', older_than => TIMESTAMP '1970-01-01 00:00:07')",
    ] {
        let error = project_at(source, start).unwrap_err();
        assert_eq!(
            error.user_error().unwrap().code().as_str(),
            "sql.admit.invalid_table_procedure_argument",
            "{source}",
        );
    }
}

#[test]
fn explicit_maintenance_refusals_keep_the_original_property_and_where_details() {
    let retain_last = "ALTER TABLE lake.ns.t EXECUTE expire_snapshots(retain_last => 0)";
    let error = project(retain_last).unwrap_err();
    let user = error.user_error().unwrap();
    assert_eq!(
        user.code().as_str(),
        "sql.admit.invalid_table_procedure_argument"
    );
    assert_eq!(
        user.message(),
        "Unable to set catalog 'lake' table procedure 'EXPIRE_SNAPSHOTS' property 'retain_last' to [0]: Number of snapshots to retain must be at least 1",
    );
    assert!(user.location().is_some());

    let error =
        project("ALTER TABLE lake.ns.t EXECUTE optimize_manifests WHERE id > 0").unwrap_err();
    let user = error.user_error().unwrap();
    assert_eq!(user.code().as_str(), "sql.admit.unsupported_statement");
    assert_eq!(
        user.message(),
        "WHERE not supported for procedure OPTIMIZE_MANIFESTS"
    );
}

#[test]
fn optimize_preparation_passes_the_bound_threshold_without_replacing_zero() {
    // The private projection must keep the admitted byte count for RewriteIntent.
    for (source, expected) in [
        ("ALTER TABLE lake.ns.t EXECUTE optimize", 104_857_600),
        (
            "ALTER TABLE lake.ns.t EXECUTE optimize(file_size_threshold => '1.5MB')",
            1_572_864,
        ),
        (
            "ALTER TABLE lake.ns.t EXECUTE optimize(file_size_threshold => '0B')",
            0,
        ),
    ] {
        assert_eq!(
            project(source).unwrap(),
            Projection::Maintenance(BoundMaintenanceProcedure::Optimize {
                file_size_threshold_bytes: expected,
                options: Default::default()
            }),
            "{source}",
        );
    }
}

#[tokio::test]
async fn table_procedures_check_the_resolved_target_then_the_read_and_import_permissions() {
    use novarocks_access_control::{
        AccessError, AccessSubject, CatalogAction as Action, StatementAccess, TableName,
    };
    use novarocks_access_control_testkit::{Call, TestPolicy};
    for procedure in [
        "optimize",
        "optimize_manifests",
        "remove_orphan_files",
        "expire_snapshots",
        "create_tag",
        "drop_tag",
        "add_files",
    ] {
        let sql = format!("ALTER TABLE lake.ns.t EXECUTE {procedure}");
        let TrinoStatement::TableExecute(node) = parse_statement(&sql).unwrap() else {
            panic!("table procedure")
        };
        let kind = novarocks_query::sql::table_procedure::declared_table_procedure_kind(
            &node.procedure_name,
        )
        .unwrap();
        let name = || TableName::new("ns", "t");
        let mut expected = vec![
            Action::ExecuteTableProcedure {
                table: name(),
                procedure: procedure.into(),
            },
            Action::SelectFromColumns {
                table: name(),
                branch: None,
                columns: Default::default(),
            },
        ];
        if procedure == "add_files" {
            expected.push(Action::InsertIntoTable {
                table: name(),
                branch: None,
            })
        }
        let expected = expected
            .into_iter()
            .map(|action| Call::Catalog("lake".into(), action))
            .collect::<Vec<_>>();
        for index in 0..=expected.len() {
            let denied = expected.get(index).cloned();
            let policy = std::sync::Arc::new(TestPolicy::default());
            policy.decide(move |_, call| {
                if denied.as_ref() == Some(call) {
                    Err(AccessError::Denied("procedure authorization".into()))
                } else {
                    Ok(())
                }
            });
            let access = StatementAccess {
                subject: AccessSubject::new("alice", vec![]).unwrap(),
                policy: policy.clone(),
            };
            let result = novarocks_query::sql::table_operation::check_table_procedure(
                &access,
                "lake",
                name(),
                &node,
                kind,
            )
            .await;
            assert_eq!(result.is_ok(), index == expected.len(), "{sql}");
            let calls = policy
                .calls()
                .into_iter()
                .map(|(_, call)| call)
                .collect::<Vec<_>>();
            assert_eq!(calls, expected[..(index + 1).min(expected.len())], "{sql}");
        }
    }
}

#[test]
fn mv_projections_share_the_statement_time_and_leave_table_defaults_unresolved() {
    use novarocks_connector_types::{
        EXPIRE_SNAPSHOTS_MIN_RETENTION_SESSION_PROPERTY,
        REMOVE_ORPHAN_FILES_MIN_RETENTION_SESSION_PROPERTY,
    };
    let project_mv = |tail: &str| {
        let sql = format!("ALTER MATERIALIZED VIEW lake.ns.v EXECUTE {tail}");
        let TrinoStatement::MaterializedViewExecute(statement) = parse_statement(&sql).unwrap()
        else {
            panic!("materialized view procedure");
        };
        let control = SqlCompileControl::unbounded();
        let bound = bind_trino_materialized_view_execute(
            &sql,
            &statement,
            &ConnectorName::parse("iceberg").unwrap(),
            &mut LiteralValues,
            "lake",
            &control,
        )?;
        project_maintenance(
            &sql,
            statement.span,
            bound,
            SystemTime::UNIX_EPOCH + Duration::from_millis(10),
            &control,
            |property| {
                Ok(Some(
                    ConnectorMaintenanceDuration::parse(match property {
                        EXPIRE_SNAPSHOTS_MIN_RETENTION_SESSION_PROPERTY => "0.4ms",
                        REMOVE_ORPHAN_FILES_MIN_RETENTION_SESSION_PROPERTY => "0.3ms",
                        _ => panic!("unexpected retention property"),
                    })
                    .unwrap(),
                ))
            },
        )
    };
    let expire = project_mv("expire_snapshots('0.5ms')").unwrap();
    assert_eq!(expire.kind(), TableProcedureKind::ExpireSnapshots);
    assert_eq!(
        expire.report_shape(),
        MaintenanceReportShape::ExpireSnapshots
    );
    let BoundMaintenanceProcedure::ExpireSnapshots {
        older_than_ms,
        retain_last,
        inputs,
    } = expire
    else {
        panic!("expiration");
    };
    assert_eq!(older_than_ms, 9);
    assert_eq!(retain_last, None);
    assert!(!inputs.clean_expired_metadata);
    assert_eq!(
        inputs.retention.requested,
        ConnectorMaintenanceDuration::parse("0.5ms").unwrap()
    );
    assert_eq!(
        inputs.retention.session_minimum,
        ConnectorMaintenanceDuration::parse("0.4ms")
    );
    let cleanup = project_mv("remove_orphan_files(retention_threshold => '0.5ms')").unwrap();
    let BoundMaintenanceProcedure::RemoveOrphanFiles {
        older_than_ms: cutoff,
        retention,
    } = cleanup
    else {
        panic!("cleanup");
    };
    assert_eq!(older_than_ms, cutoff);
    assert_eq!(retention.requested, inputs.retention.requested);
    assert_eq!(
        retention.session_minimum,
        ConnectorMaintenanceDuration::parse("0.3ms")
    );
    for tail in [
        "optimize(NULL)",
        "expire_snapshots(NULL)",
        "remove_orphan_files(NULL)",
    ] {
        let error = project_mv(tail).unwrap_err();
        let user = error.user_error().unwrap();
        assert_eq!(
            user.code().as_str(),
            "sql.admit.invalid_table_procedure_argument"
        );
        assert!(user.message().contains("cannot be NULL"));
        assert!(user.location().is_some());
    }
    assert!(project_mv("remove_orphan_files('10ms')").is_err());
    assert!(project_mv("expire_snapshots('10ms', 0)").is_err());
    assert!(matches!(
        project_mv("expire_snapshots('10ms', 3, true)").unwrap(),
        BoundMaintenanceProcedure::ExpireSnapshots {
            older_than_ms: 0,
            retain_last: Some(3),
            inputs: ConnectorExpireSnapshotsExecute {
                clean_expired_metadata: true,
                ..
            }
        }
    ));
    assert_eq!(
        project_mv("optimize").unwrap(),
        BoundMaintenanceProcedure::Optimize {
            file_size_threshold_bytes: 104_857_600,
            options: Default::default(),
        }
    );
    assert_eq!(
        project_mv("optimize_manifests").unwrap(),
        BoundMaintenanceProcedure::RewriteManifests
    );
}

#[tokio::test]
async fn mv_procedures_check_only_the_public_view_as_the_caller() {
    use novarocks_access_control::{
        AccessSubject, CatalogAction as Action, StatementAccess, TableName,
    };
    use novarocks_access_control_testkit::{Call, TestPolicy};
    let sql = "ALTER MATERIALIZED VIEW lake.ns.v EXECUTE OPTIMIZE";
    let TrinoStatement::MaterializedViewExecute(statement) = parse_statement(sql).unwrap() else {
        panic!("materialized view procedure");
    };
    let policy = Arc::new(TestPolicy::default());
    policy.decide(|_, _| Ok(()));
    let access = StatementAccess {
        subject: AccessSubject::new("alice", vec![]).unwrap(),
        policy: policy.clone(),
    };
    let view = TableName::new("ns", "v");
    novarocks_query::sql::table_operation::check_mv_procedure(
        &access,
        "lake",
        view.clone(),
        &statement,
    )
    .await
    .unwrap();
    assert_eq!(
        policy
            .calls()
            .into_iter()
            .map(|(subject, call)| {
                assert_eq!(subject.user().as_ref(), "alice");
                call
            })
            .collect::<Vec<_>>(),
        vec![
            Call::Catalog(
                "lake".into(),
                Action::ExecuteTableProcedure {
                    table: view.clone(),
                    procedure: "optimize".into(),
                }
            ),
            Call::Catalog(
                "lake".into(),
                Action::SelectFromColumns {
                    table: view,
                    branch: None,
                    columns: Default::default(),
                }
            ),
        ]
    );
}
