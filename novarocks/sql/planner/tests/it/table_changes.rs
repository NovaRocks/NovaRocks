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

use arrow::datatypes::DataType;
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_catalog_types::schema::ColumnDef;
use novarocks_connector_types::{ConnectorName, LocalConnectorBinding};
use novarocks_scalar_types::FunctionValueType;
use novarocks_sql::column_value_type::ColumnValueType;
use novarocks_sql::{
    analyze_error::AnalyzeErrorKind,
    binding::SqlTableBindingAllocator,
    compiler::{
        CatalogQualification, CatalogQualifications, SqlCompileControl, SqlCompileError,
        SqlCompileProgress, SqlCompileProgressError, SqlCompiler, SqlFactBatch, SqlNeedBatch,
        TableChangesFact, TableChangesSelectors,
    },
    sql_mode::{SqlSemanticSettings, StatementSessionEnvironment},
};

pub(super) fn qualifications(connector: &str) -> CatalogQualifications {
    let connector = ConnectorName::parse(connector).unwrap();
    let descriptor =
        LocalConnectorBinding::try_new(connector.clone(), "ice", [17; 16], "fixture-selection")
            .unwrap();
    let binding = descriptor.binding_key().clone();
    let mut qualified = CatalogQualifications::default();
    qualified
        .record(
            binding.catalog_name.clone(),
            CatalogQualification::Ready { connector, binding },
        )
        .unwrap();
    qualified
}

fn start(
    sql: &str,
    connector: &str,
    control: &SqlCompileControl,
) -> Result<SqlCompileProgress, SqlCompileProgressError> {
    let semantics = SqlSemanticSettings::default().with_statement_session(Some(
        StatementSessionEnvironment::new(
            novarocks_connector_types::ConnectorIdentity::new("reader", vec![]).unwrap(),
            Some("ice".into()),
            Some("fixture".into()),
        ),
    ));
    let mut session = super::fixtures::session(semantics, true);
    session.current_catalog = Some("ice".into());
    let request = super::fixtures::table_free_request(
        crate::fixtures::without_builtins(),
        sql,
        session,
        control,
    )
    .with_catalog_qualifications(qualifications(connector));
    SqlCompiler::start(request.try_into_completion()?, control)
}

fn finish_description(
    sql: &str,
    control: &SqlCompileControl,
) -> Result<SqlCompileProgress, SqlCompileProgressError> {
    let SqlCompileProgress::Incomplete(compilation) = start(sql, "iceberg", control)? else {
        panic!("table_changes must request an exact catalog description");
    };
    let SqlNeedBatch::TableChanges(needs) = compilation.needs() else {
        panic!(
            "expected only table_changes needs, received {:?}",
            compilation.needs()
        );
    };
    assert_eq!(needs.len(), 1, "one original table_changes occurrence");
    let mut bindings = SqlTableBindingAllocator::new_unique().unwrap();
    let binding = bindings.allocate().unwrap();
    let column = |name: &str, ty| {
        ColumnDef::from_value_type(name.into(), FunctionValueType::new(ty, false), None).unwrap()
    };
    let fact = TableChangesFact::new(
        &needs[0],
        &TableChangesSelectors {
            relation: TableIdentity::new("ice", "fixture", "events"),
            start_snapshot_id: 1,
            end_snapshot_id: 2,
        },
        binding,
        vec![
            column("_change_type", DataType::Utf8),
            column("_change_type", DataType::Utf8),
            column("_change_ordinal", DataType::Int32),
            column("_change_version_id", DataType::Int64),
            column(
                "_change_timestamp",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
            ),
            column("order_id", DataType::Int64),
        ],
    )?;
    let access = fact.relation_access();
    assert_eq!(
        access.relation().unwrap().relation,
        TableIdentity::new("ice", "fixture", "events")
    );
    assert_eq!(access.span, needs[0].span());
    assert_eq!(
        access.relation().unwrap().columns,
        [
            "order_id",
            "_change_type",
            "_change_ordinal",
            "_change_version_id",
            "_change_timestamp"
        ]
        .map(String::from)
        .into()
    );
    SqlCompiler::finish(
        compilation,
        SqlFactBatch::TableChanges(Box::new([fact])),
        control,
    )
}

#[test]
fn table_changes_has_no_statistics_request_and_binds_duplicate_columns_by_occurrence() {
    let control = SqlCompileControl::unbounded();
    let sql = "SELECT ordinal, event_type, business_type FROM
        TABLE(system.table_changes('fixture', 'events', 1, 2)) AS e(business_type, event_type, ordinal, version_id, change_time, id)";
    let SqlCompileProgress::Incomplete(compilation) = finish_description(sql, &control).unwrap()
    else {
        panic!("expected connector read request");
    };
    let SqlNeedBatch::ConnectorReads(needs) = compilation.needs() else {
        panic!(
            "event source must never request ordinary snapshot statistics, received {:?}",
            compilation.needs()
        );
    };
    let [need] = needs.as_ref() else {
        panic!("one event source")
    };
    let mut positions = need
        .columns()
        .iter()
        .map(|col| col.relation_column_index().unwrap())
        .collect::<Vec<_>>();
    positions.sort_unstable();
    assert_eq!(positions, [0, 1, 2]);
    assert!(need.predicates().is_empty());
}

#[test]
fn table_changes_authorizes_full_endpoint_before_ordinal_projection() {
    let control = SqlCompileControl::unbounded();
    let SqlCompileProgress::Incomplete(compilation) = finish_description(
        "SELECT _change_ordinal FROM TABLE(ice.system.table_changes('fixture', 'events', 1, 2))",
        &control,
    )
    .unwrap() else {
        panic!("expected a projected read")
    };
    let SqlNeedBatch::ConnectorReads(needs) = compilation.needs() else {
        panic!("expected a projected read")
    };
    assert_eq!(needs[0].columns().len(), 1);
    assert_eq!(needs[0].columns()[0].relation_column_index(), Some(2));
}

#[test]
fn table_changes_direct_reference_to_duplicate_name_is_ambiguous() {
    let control = SqlCompileControl::unbounded();
    let result = finish_description(
        "SELECT _change_type FROM TABLE(ice.system.table_changes('fixture', 'events', 1, 2))",
        &control,
    );
    let Err(SqlCompileProgressError::Compile(SqlCompileError::Analyze(error))) = result else {
        panic!("expected ambiguity for duplicate name");
    };
    assert_eq!(error.kind(), AnalyzeErrorKind::AmbiguousName);
}

#[test]
fn table_changes_resolves_function_before_binding_its_arguments() {
    let control = SqlCompileControl::unbounded();
    let sql = "SELECT * FROM TABLE(ice.system.table_changes('fixture', 'events', 1 / 0, 2))";
    let Err(SqlCompileProgressError::Compile(SqlCompileError::Analyze(error))) =
        start(sql, "paimon", &control)
    else {
        panic!("expected FUNCTION_NOT_FOUND");
    };
    assert_eq!(error.kind(), AnalyzeErrorKind::UnknownFunction);
}

#[test]
fn table_changes_requests_one_description_per_call_and_reuses_a_cte_call() {
    let control = SqlCompileControl::unbounded();
    let sql = "WITH old_window AS (
        SELECT * FROM TABLE(ice.system.table_changes('fixture', 'events', 1, 2))
    ), new_window AS (
        SELECT * FROM TABLE(ice.system.table_changes(
            table_name => 'events', end_snapshot_id => 4,
            schema_name => CURRENT_SCHEMA, start_snapshot_id => 3))
    )
    SELECT * FROM old_window
    UNION ALL SELECT * FROM old_window
    UNION ALL SELECT * FROM new_window";
    let SqlCompileProgress::Incomplete(compilation) = start(sql, "iceberg", &control).unwrap()
    else {
        panic!("table_changes needs its original descriptions");
    };
    let SqlNeedBatch::TableChanges(needs) = compilation.needs() else {
        panic!("expected only table_changes needs");
    };
    let [older, newer] = needs.as_ref() else {
        panic!("only the two actual call sites should be prepared");
    };
    assert_ne!(older.span(), newer.span());
    assert_ne!(older.id(), newer.id());
}

#[test]
fn table_changes_reports_typed_argument_binding_errors() {
    let control = SqlCompileControl::unbounded();
    for (arguments, expected) in [
        ("'fixture', 'events', 1", AnalyzeErrorKind::MissingArgument),
        (
            "'fixture', 'events', start_snapshot_id => 1, end_snapshot_id => 2",
            AnalyzeErrorKind::InvalidArgument,
        ),
        (
            "schema_name => 'fixture', table_name => 'events',
             start_snapshot_id => 1, start_snapshot_id => 2",
            AnalyzeErrorKind::InvalidFunctionArgument,
        ),
        (
            "schema_name => 'fixture', table_name => 'events',
             start_snapshot_id => 1, unknown => 2",
            AnalyzeErrorKind::InvalidFunctionArgument,
        ),
        (
            "'fixture', 'events', '1', 2",
            AnalyzeErrorKind::TypeMismatch,
        ),
    ] {
        let sql = format!("SELECT * FROM TABLE(ice.system.table_changes({arguments}))");
        let Err(SqlCompileProgressError::Compile(SqlCompileError::Analyze(error))) =
            start(&sql, "iceberg", &control)
        else {
            panic!("expected typed argument error: {arguments}");
        };
        assert_eq!(error.kind(), expected, "{arguments}: {error}");
        assert!(error.span().is_some());
    }
}

#[test]
fn table_changes_types_selectors_from_the_original_execute_bindings() {
    use novarocks_sql::compiler::{SqlCompileIntent, SqlPreparedParameters, SqlStatementInput};
    use novarocks_sql_parser::parser::{parse_expression, parse_statement};
    use std::sync::Arc;

    let sql = "SELECT * FROM TABLE(ice.system.table_changes('fixture', 'events', ?, 9))";
    let statement = parse_statement(sql).unwrap();
    let control = SqlCompileControl::unbounded();
    let run = |value: &str| {
        let parameters = SqlPreparedParameters::bind(
            &statement,
            vec![parse_expression(value).unwrap()],
            Arc::from(value),
        )
        .unwrap();
        let request = super::fixtures::plan_request(
            crate::fixtures::without_builtins(),
            SqlStatementInput::parsed_query(novarocks_sql_testkit::parse_query(sql))
                .with_prepared_parameters(Arc::new(parameters)),
            SqlCompileIntent::Query,
            super::fixtures::session(Default::default(), true),
            &control,
        )
        .with_catalog_qualifications(qualifications("iceberg"));
        SqlCompiler::start(request.try_into_completion()?, &control)
    };
    let SqlCompileProgress::Incomplete(compilation) = run("7").unwrap() else {
        panic!("bound arguments still require the original table_changes observation");
    };
    let SqlNeedBatch::TableChanges(needs) = compilation.needs() else {
        panic!("a bound BIGINT must proceed to the table_changes fact owner");
    };
    assert_eq!(
        needs[0].arguments()[2].value_type().data_type(),
        &DataType::Int64
    );
    let Err(SqlCompileProgressError::Compile(SqlCompileError::Analyze(error))) = run("'7'") else {
        panic!("a bound VARCHAR must be rejected against the BIGINT argument declaration");
    };
    assert_eq!(error.kind(), AnalyzeErrorKind::TypeMismatch);
}
