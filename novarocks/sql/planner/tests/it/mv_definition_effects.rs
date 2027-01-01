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
mod mv_persistence;

use std::error::Error;
use std::sync::Arc;

use arrow::datatypes::DataType;
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_scalar_types::{
    FunctionValueType, StatementStartUtc, StatementTimeEnvironment, TimeZoneKey,
};
use novarocks_sql::analyze_error::{AnalyzeError, AnalyzeErrorKind};
use novarocks_sql::compiler::{
    CheckContext, CheckSubject, SqlAnalyzeRequest, SqlCancellationObservation, SqlCompileControl,
    SqlCompileError, SqlCompileIntent, SqlCompiler, SqlMvDefinitionAnalysis,
    SqlMvRefreshAnalysisContext, SqlPlannerTableSnapshot, SqlPlanningEnvironment,
    SqlStatementInput, analyze_mv_refresh_input,
};
use novarocks_sql::planning::catalog::{
    PlannerMemoryCatalog, PlannerTableProvider, ResolvedAnalyzerTable, SqlViewColumn,
    SqlViewDefinition, SqlViewDialect, SqlViewOrigin,
};
use novarocks_sql::planning::mv::SqlResolvedMvRefreshInput;
use novarocks_sql::sql_mode::{SqlSemanticSettings, StatementSessionEnvironment};
use novarocks_sql_testkit::{parse_query, sql_fixture_constant_policy};

use crate::fixtures::session;

const DATABASE: &str = "fixture";
const VOLATILE_RANDOM: &str = "volatile function 'random'";
const SESSION_ZONE: &str = "session time zone";
const EXPLICIT_ZONE: &str = "explicit time zone";
const CALLER_SESSION: &str = "caller's session";

fn analyze(
    authors: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
    catalog: &dyn PlannerTableProvider,
    control: SqlCompileControl,
) -> Result<SqlResolvedMvRefreshInput, SqlCompileError> {
    analyze_as(CheckSubject::Statement, authors, sql, catalog, control)
        .map(|analysis| analysis.refresh_input)
}

fn analyze_as(
    subject: CheckSubject,
    authors: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
    catalog: &dyn PlannerTableProvider,
    control: SqlCompileControl,
) -> Result<SqlMvDefinitionAnalysis, SqlCompileError> {
    let catalog = SqlPlannerTableSnapshot::new(catalog);
    analyze_mv_refresh_input(SqlMvRefreshAnalysisContext {
        query: parse_query(sql),
        current_database: DATABASE.into(),
        catalog: &catalog,
        functions: authors.metadata(),
        sealed_functions: authors.clone(),
        constant_policy: sql_fixture_constant_policy(),
        control,
        subject,
    })
}

fn analyze_definition(
    authors: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
) -> Result<SqlResolvedMvRefreshInput, SqlCompileError> {
    analyze(
        authors,
        sql,
        &PlannerMemoryCatalog::default(),
        SqlCompileControl::unbounded(),
    )
}

fn analyze_error(failure: SqlCompileError) -> AnalyzeError {
    let SqlCompileError::Analyze(error) = failure else {
        panic!("expected a typed SQL analysis error: {failure:?}");
    };
    error
}

fn assert_effect(failure: SqlCompileError, diagnostic: &str) -> AnalyzeError {
    let error = analyze_error(failure);
    assert_eq!(
        error.kind(),
        AnalyzeErrorKind::MvDefinitionEffect,
        "{error}"
    );
    assert!(error.message().contains(diagnostic), "{error}");
    error
}

fn assert_source_location(error: &AnalyzeError, sql: &str, expected: &str) {
    let span = error.span().expect("original SQL location");
    let fragment = &sql[span.start()..span.end()];
    assert!(fragment.contains(expected), "{fragment:?} in {sql:?}");
}

struct StoredViewCatalog(SqlViewDefinition);

impl StoredViewCatalog {
    fn new(sql: &str, value_type: FunctionValueType) -> Self {
        Self(SqlViewDefinition {
            materialized: false,
            execution_mode: novarocks_connector_types::ViewExecutionMode::Invoker,
            identity: TableIdentity::new("iceberg", DATABASE, "v"),
            origin: SqlViewOrigin::Iceberg {
                uuid: [7; 16],
                version_id: 1,
            },
            dialect: SqlViewDialect::Trino,
            version: "fixture-view-version-1".into(),
            raw_sql: sql.into(),
            default_catalog: "iceberg".into(),
            default_database: DATABASE.into(),
            columns: Arc::new([SqlViewColumn {
                name: "x".into(),
                value_type,
            }]),
        })
    }

    fn analyze_mv(
        &self,
        authors: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    ) -> Result<SqlResolvedMvRefreshInput, SqlCompileError> {
        analyze(
            authors,
            "SELECT x FROM v",
            self,
            SqlCompileControl::unbounded(),
        )
    }

    fn analyze_ordinary_read(
        &self,
        authors: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
        semantics: SqlSemanticSettings,
    ) -> Result<(), SqlCompileError> {
        let catalog = SqlPlannerTableSnapshot::new(self);
        SqlCompiler::analyze(SqlAnalyzeRequest::new(
            SqlStatementInput::parsed_query(parse_query("SELECT x FROM v")),
            SqlCompileIntent::AnalyzeOnly,
            session(semantics, false),
            SqlPlanningEnvironment::Distributed,
            &catalog,
            authors.metadata(),
            authors.clone(),
            None,
            sql_fixture_constant_policy(),
            SqlCompileControl::unbounded(),
        ))?;
        Ok(())
    }
}

impl PlannerTableProvider for StoredViewCatalog {
    fn resolve_table_for_analysis(
        &self,
        _catalog: Option<&str>,
        database: &str,
        table: &str,
    ) -> Result<ResolvedAnalyzerTable, String> {
        Err(format!("Unknown fixture table {database}.{table}"))
    }

    fn resolve_view_for_analysis(
        &self,
        catalog: Option<&str>,
        database: &str,
        view: &str,
    ) -> Result<Option<&SqlViewDefinition>, AnalyzeError> {
        Ok((catalog.is_none_or(|name| name == self.0.identity.catalog)
            && database == self.0.identity.namespace
            && view == self.0.identity.table)
            .then_some(&self.0))
    }
}

#[test]
fn entire_definition_includes_unreachable_calls_and_discarded_exists_projection() {
    for (dependent, deterministic) in [
        (
            "SELECT IF(false, random(), 0e0) AS x",
            "SELECT IF(false, abs(1e0), 0e0) AS x",
        ),
        (
            "WITH q AS (SELECT random() AS r) SELECT q.r AS x FROM q",
            "WITH q AS (SELECT abs(1e0) AS r) SELECT q.r AS x FROM q",
        ),
        (
            "SELECT r AS x FROM (SELECT random() AS r) q",
            "SELECT r AS x FROM (SELECT abs(1e0) AS r) q",
        ),
        (
            "SELECT transform(ARRAY[1e0], n -> n + random()) AS x",
            "SELECT transform(ARRAY[1e0], n -> n + abs(1e0)) AS x",
        ),
        (
            "SELECT 1 AS x WHERE EXISTS (SELECT random() AS r FROM (VALUES 1) t(k))",
            "SELECT 1 AS x WHERE EXISTS (SELECT abs(1e0) AS r FROM (VALUES 1) t(k))",
        ),
    ] {
        let error = assert_effect(
            analyze_definition(installed![Numeric, Collection, Value], dependent).unwrap_err(),
            VOLATILE_RANDOM,
        );
        assert_source_location(&error, dependent, "random()");
        let admitted =
            analyze_definition(installed![Numeric, Collection, Value], deterministic).unwrap();
        assert_eq!(admitted.analysis_facts().output_columns[0].name, "x");
    }
}

#[test]
fn expanded_view_retains_original_effect_source_and_ordinary_read() {
    let sql = "SELECT IF(false, random(), 0e0) AS x";
    let view = StoredViewCatalog::new(sql, FunctionValueType::new(DataType::Float64, false));
    let error = assert_effect(
        view.analyze_mv(installed![Numeric, Value]).unwrap_err(),
        VOLATILE_RANDOM,
    );
    assert_eq!(error.stored_view_definition_source(), Some(sql));
    let original = error
        .source()
        .and_then(|cause| cause.downcast_ref::<AnalyzeError>())
        .expect("original stored view analysis cause");
    assert_eq!(original.kind(), AnalyzeErrorKind::MvDefinitionEffect);
    assert_source_location(original, sql, "random()");
    view.analyze_ordinary_read(installed![Numeric, Value], SqlSemanticSettings::default())
        .unwrap();
}

#[test]
fn caller_session_is_detected_before_current_syntax_becomes_a_constant() {
    for (syntax, nullable) in [
        ("CURRENT_USER", false),
        ("CURRENT_CATALOG", true),
        ("CURRENT_SCHEMA", true),
    ] {
        let sql = format!("SELECT {syntax} AS x");
        let error = assert_effect(
            analyze_definition(crate::fixtures::without_builtins(), &sql).unwrap_err(),
            CALLER_SESSION,
        );
        assert_source_location(&error, &sql, syntax);
        let view = StoredViewCatalog::new(&sql, FunctionValueType::new(DataType::Utf8, nullable));
        let error = assert_effect(
            view.analyze_mv(crate::fixtures::without_builtins())
                .unwrap_err(),
            CALLER_SESSION,
        );
        assert_eq!(error.stored_view_definition_source(), Some(sql.as_str()));
        view.analyze_ordinary_read(
            crate::fixtures::without_builtins(),
            SqlSemanticSettings::default().with_statement_session(Some(
                StatementSessionEnvironment::new(
                    novarocks_connector_types::ConnectorIdentity::new("reader", vec![]).unwrap(),
                    Some("caller".into()),
                    Some("session_schema".into()),
                ),
            )),
        )
        .unwrap();
    }
}

#[test]
fn a_sample_is_volatile_for_every_percentage() {
    for percentage in ["0", "50", "100"] {
        let sql = format!("SELECT x FROM (VALUES 1) t(x) TABLESAMPLE BERNOULLI ({percentage})");
        assert_effect(
            analyze_definition(installed![Numeric, Value], &sql).unwrap_err(),
            VOLATILE_RANDOM,
        );
    }
}

#[test]
fn starting_subject_is_recorded_without_supplying_a_session_value() {
    let etl = CheckSubject::Explicit(
        novarocks_connector_types::ConnectorIdentity::new("7", vec!["writers".into()]).unwrap(),
    );
    let literal = StoredViewCatalog::new(
        "SELECT 1 AS x",
        FunctionValueType::new(DataType::Int32, false),
    );
    let analysis = analyze_as(
        etl.clone(),
        crate::fixtures::without_builtins(),
        "SELECT x FROM v",
        &literal,
        SqlCompileControl::unbounded(),
    )
    .unwrap();
    let [read] = &*analysis.access else {
        panic!("expected the stored view read: {:?}", analysis.access);
    };
    let relation = read.relation().expect("stored view relation");
    assert_eq!(relation.relation, literal.0.identity);
    assert!(relation.columns.iter().eq(["x"]));
    assert_eq!(
        read.context,
        CheckContext {
            subject: etl.clone(),
            delegated: false,
        }
    );

    // View arguments are evaluated with the subject's identity. An MV
    // definition must refuse them before that user name becomes a value.
    let sql = "SELECT sequential_number AS x FROM TABLE(sequence(1, CAST(CURRENT_USER AS BIGINT)))";
    let view = StoredViewCatalog::new(sql, FunctionValueType::new(DataType::Int64, false));
    let error = assert_effect(
        analyze_as(
            etl,
            installed![Conversion, Numeric, Value],
            "SELECT x FROM v",
            &view,
            SqlCompileControl::unbounded(),
        )
        .unwrap_err(),
        CALLER_SESSION,
    );
    assert_eq!(error.stored_view_definition_source(), Some(sql));
}

#[test]
fn current_groups_uses_the_callers_session_even_through_a_view() {
    let sql = "SELECT current_groups() AS x";
    let error = assert_effect(
        analyze_definition(installed![System], sql).unwrap_err(),
        CALLER_SESSION,
    );
    assert_source_location(&error, sql, "current_groups()");
    let declared = FunctionValueType::new(
        DataType::List(Arc::new(arrow::datatypes::Field::new(
            "item",
            DataType::Utf8,
            true,
        ))),
        false,
    );
    let view = StoredViewCatalog::new(sql, declared.clone());
    let error = assert_effect(
        view.analyze_mv(installed![System]).unwrap_err(),
        CALLER_SESSION,
    );
    assert_eq!(error.stored_view_definition_source(), Some(sql));
    for (user, groups) in [
        ("alice", vec![]),
        ("bob", vec!["read".into(), "write".into()]),
    ] {
        let caller = novarocks_connector_types::ConnectorIdentity::new(user, groups).unwrap();
        let session = StatementSessionEnvironment::new(caller, None, None);
        view.analyze_ordinary_read(
            installed![System],
            SqlSemanticSettings::default().with_statement_session(Some(session)),
        )
        .unwrap();
    }
    let constant = "SELECT ARRAY['read'] AS x";
    analyze_definition(installed![Collection], constant).unwrap();
    StoredViewCatalog::new(constant, declared)
        .analyze_mv(installed![Collection])
        .unwrap();
}

#[test]
fn temporal_policy_uses_selected_overloads_and_conversion_sites() {
    for sql in [
        "SELECT format_datetime(TIMESTAMP '2024-03-01 00:00:00', 'MMMM') AS x",
        "SELECT format_datetime(TIMESTAMP '2024-03-01 00:00:00 UTC', 'MMMM') AS x",
    ] {
        let error = assert_effect(
            analyze_definition(installed![Temporal, Conversion], sql).unwrap_err(),
            CALLER_SESSION,
        );
        assert_source_location(&error, sql, "format_datetime");
    }
    assert_effect(
        analyze_definition(
            installed![Temporal],
            "SELECT parse_datetime('2024', 'yyyy') AS x",
        )
        .unwrap_err(),
        "statement instant",
    );
    let implicit = "SELECT to_unixtime(TIMESTAMP '2024-01-01 00:00:00') AS x";
    let error = assert_effect(
        analyze_definition(installed![Temporal, Conversion], implicit).unwrap_err(),
        SESSION_ZONE,
    );
    assert_source_location(&error, implicit, "TIMESTAMP '2024-01-01 00:00:00'");
    assert!(error.message().contains(EXPLICIT_ZONE), "{error}");

    let epoch = "SELECT from_unixtime(0e0) AS x";
    let error = assert_effect(
        analyze_definition(installed![Temporal, Conversion], epoch).unwrap_err(),
        SESSION_ZONE,
    );
    assert_source_location(&error, epoch, "from_unixtime(0e0)");
    assert!(error.message().contains(EXPLICIT_ZONE), "{error}");

    let clock = "SELECT CURRENT_TIMESTAMP AS x";
    let error = assert_effect(
        analyze_definition(installed![Temporal, Conversion], clock).unwrap_err(),
        "statement",
    );
    assert_source_location(&error, clock, "CURRENT_TIMESTAMP");

    for sql in [
        "SELECT to_unixtime(TIMESTAMP '2024-01-01 00:00:00 UTC') AS x",
        "SELECT from_unixtime(0e0, 'UTC') AS x",
        "SELECT to_iso8601(from_iso8601_date('2024-03-01')) AS x",
        "SELECT to_iso8601(TIMESTAMP '2024-03-01 00:00:00 UTC') AS x",
        "SELECT CAST(DECIMAL '12.5' AS DECIMAL(4,1)) + DECIMAL '1.0' AS x",
    ] {
        let admitted = analyze_definition(installed![Numeric, Temporal, Conversion], sql).unwrap();
        assert_eq!(admitted.analysis_facts().output_columns[0].name, "x");
    }
}

#[test]
fn expanded_view_retains_explicit_and_dependent_time_zone_semantics() {
    let dependent =
        "SELECT CAST(TIMESTAMP '2024-01-01 00:00:00' AS TIMESTAMP(6) WITH TIME ZONE) AS x";
    let deterministic =
        "SELECT CAST(TIMESTAMP '2024-01-01 00:00:00 UTC' AS TIMESTAMP(6) WITH TIME ZONE) AS x";
    let declared = novarocks_expression::typing::temporal_function_value_type(
        novarocks_scalar_types::TemporalType::TimestampWithTimeZone(
            novarocks_scalar_types::TemporalPrecision::MICROSECONDS,
        ),
        false,
    )
    .unwrap();
    let view = StoredViewCatalog::new(dependent, declared.clone());
    let error = assert_effect(
        view.analyze_mv(installed![Conversion]).unwrap_err(),
        SESSION_ZONE,
    );
    assert_eq!(error.stored_view_definition_source(), Some(dependent));
    assert!(error.message().contains(EXPLICIT_ZONE), "{error}");
    view.analyze_ordinary_read(
        installed![Conversion],
        SqlSemanticSettings::default().with_statement_time(StatementTimeEnvironment {
            locale: novarocks_scalar_types::TemporalLocale::English,
            start: StatementStartUtc::try_new(1_704_067_200, 0).unwrap(),
            zone: TimeZoneKey::parse("America/New_York").unwrap(),
        }),
    )
    .unwrap();

    let admitted = StoredViewCatalog::new(deterministic, declared)
        .analyze_mv(installed![Conversion])
        .unwrap();
    let [dependency] = admitted.view_dependencies() else {
        panic!("expected the exact source view version");
    };
    assert_eq!(dependency.version(), "fixture-view-version-1");
    assert_eq!(dependency.iceberg_version(), Some(([7; 16], 1)));
}

#[test]
fn a_sort_key_has_the_effects_of_the_output_column_it_names() {
    // The output stamp hides the input stamp. Only the zoned one converts
    // without the session zone.
    let deterministic = "SELECT TIMESTAMP '2024-01-01 00:00:00 UTC' AS stamp         FROM (VALUES (TIMESTAMP '2024-01-01 00:00:00', 2)) t(stamp, tie)         ORDER BY to_unixtime(stamp) + t.tie";
    analyze_definition(installed![Numeric, Temporal, Conversion], deterministic).unwrap();

    let dependent = "SELECT TIMESTAMP '2024-01-01 00:00:00' AS stamp         FROM (VALUES (TIMESTAMP '2024-01-01 00:00:00 UTC', 2)) t(stamp, tie)         ORDER BY to_unixtime(stamp) + t.tie";
    let error = assert_effect(
        analyze_definition(installed![Numeric, Temporal, Conversion], dependent).unwrap_err(),
        SESSION_ZONE,
    );
    assert!(error.message().contains(EXPLICIT_ZONE), "{error}");

    let missing = deterministic.replace("t.tie", "t.missing");
    let independent = missing.replace("to_unixtime(stamp)", "0e0");
    let baseline = analyze_error(
        analyze_definition(installed![Numeric, Temporal, Conversion], &independent).unwrap_err(),
    );
    let error = analyze_error(
        analyze_definition(installed![Numeric, Temporal, Conversion], &missing).unwrap_err(),
    );
    assert_eq!(error.kind(), AnalyzeErrorKind::UnknownColumn, "{error}");
    assert_eq!(error.message(), baseline.message());
}

#[test]
fn stored_view_order_by_refusal_rebases_the_original_span_once() {
    let sql = "SELECT 1 AS x ORDER BY from_unixtime(0e0)";
    let view = StoredViewCatalog::new(sql, FunctionValueType::new(DataType::Int32, false));
    let error = assert_effect(
        view.analyze_mv(installed![Temporal]).unwrap_err(),
        SESSION_ZONE,
    );
    assert_eq!(error.stored_view_definition_source(), Some(sql));
    let original = error
        .source()
        .and_then(|cause| cause.downcast_ref::<AnalyzeError>())
        .expect("original stored view analysis cause");
    assert_source_location(original, sql, "from_unixtime(0e0)");
    assert!(original.source().is_none(), "{original}");
}

#[test]
fn compilation_cancellation_retains_its_typed_result() {
    struct Cancelled;
    impl SqlCancellationObservation for Cancelled {
        fn is_cancelled(&self) -> bool {
            true
        }
    }

    let result = analyze(
        crate::fixtures::without_builtins(),
        "SELECT IF(false, random(), 0e0) AS x",
        &PlannerMemoryCatalog::default(),
        SqlCompileControl::new(None, Arc::new(Cancelled)),
    );
    assert_eq!(result.unwrap_err(), SqlCompileError::Cancelled);
}

#[test]
fn mv_syntax_uses_only_the_supplied_catalogue_for_public_functions() {
    use novarocks_functions::testkit::{bundle_metadata, scalar_subset};
    use novarocks_sql::planning::mv::{classify_incremental_mv_query, query_has_aggregate_surface};

    let raw = bundle_metadata(&[
        &novarocks_aggregate_functions::AggregateFunctions,
        &novarocks_window_functions::WindowFunctions,
    ]);
    let product: &dyn novarocks_sql::compiler::SqlFunctionCatalog = &raw;
    let reduced = scalar_subset(
        &bundle_metadata(&[&novarocks_numeric_functions::NumericFunctions]),
        &["rand"],
    );
    let reduced_metadata = reduced.metadata();
    for name in ["sum", "approx_distinct"] {
        assert!(product.contains_aggregate(name));
        let query = parse_query(&format!("select {name}(k) from ice.ns.orders"));
        assert!(query_has_aggregate_surface(product, &query));
        assert!(!query_has_aggregate_surface(reduced_metadata, &query));
    }
    for sql in [
        "select overlay(max(name) placing 'x' from 1) from ice.ns.orders",
        "select overlay(name placing max(name) from 1) from ice.ns.orders",
        "select overlay(name placing 'x' from sum(k)) from ice.ns.orders",
        "select overlay(name placing 'x' from 1 for sum(k)) from ice.ns.orders",
    ] {
        assert!(
            query_has_aggregate_surface(product, &parse_query(sql)),
            "{sql}"
        );
    }
    let scalar = parse_query("select overlay(name placing 'x' from 1 for 2) from ice.ns.orders");
    assert!(!query_has_aggregate_surface(product, &scalar));
    let window = parse_query("select row_number() from ice.ns.orders");
    assert!(classify_incremental_mv_query(product, &window).is_err());
    assert!(classify_incremental_mv_query(reduced_metadata, &window).is_ok());
}

#[test]
fn mv_session_scalar_checks_the_statement_execution_view() {
    use novarocks_functions::testkit::{bundle_metadata, scalar_subset};
    use novarocks_sql::planning::mv::classify_incremental_mv_query;

    let query = parse_query("select current_groups() from ice.ns.orders");
    let raw = bundle_metadata(&[
        &novarocks_numeric_functions::NumericFunctions,
        &novarocks_system_functions::SystemFunctions,
    ]);
    let product: &dyn novarocks_sql::compiler::SqlFunctionCatalog = &raw;
    let metadata_only = product.snapshot_for_scalar_presence();
    assert!(classify_incremental_mv_query(metadata_only.as_ref(), &query).is_err());
    for (names, rejected) in [
        (&["rand", "current_groups"][..], true),
        (&["rand"][..], false),
    ] {
        let functions = product.snapshot_with_execution(Arc::new(scalar_subset(&raw, names)));
        assert_eq!(
            classify_incremental_mv_query(functions.as_ref(), &query).is_err(),
            rejected
        );
    }
}

fn policy_table(
    ids: &mut novarocks_sql::binding::SqlTableBindingAllocator,
    name: &str,
    nullable: bool,
    selector: novarocks_connector_types::ConnectorReadSelector,
) -> ResolvedAnalyzerTable {
    use novarocks_connector_types::ConnectorTablePlanningFacts;
    use novarocks_sql::planning::catalog::{
        ConnectorReadTableFacts, materialize_connector_read_table,
    };
    let columns = ["amount", "region"].map(|name| novarocks_catalog_types::schema::ColumnDef {
        name: name.into(),
        data_type: DataType::Int64,
        nullable,
        write_default: None,
        logical_type: None,
    });
    materialize_connector_read_table(ConnectorReadTableFacts {
        catalog: "iceberg".into(),
        namespace: DATABASE.into(),
        table: name.into(),
        columns: columns.to_vec(),
        iceberg_row_lineage_metadata_columns: vec![],
        schema: Arc::new(arrow::datatypes::Schema::new(
            columns
                .iter()
                .map(|c| arrow::datatypes::Field::new(&c.name, DataType::Int64, nullable))
                .collect::<Vec<_>>(),
        )),
        binding: ids.allocate().unwrap(),
        selector,
        planning_facts: ConnectorTablePlanningFacts::empty(),
    })
    .unwrap()
    .into_resolved_table()
}

#[test]
fn nullable_storage_is_preserved_when_read_through_the_public_mv_name() {
    use novarocks_sql::compiler::{CatalogRelationFact, SqlCapturedCatalogPreparation};
    use novarocks_sql::planning::catalog::project_public_mv_storage;
    let mut ids = novarocks_sql::binding::SqlTableBindingAllocator::new_unique().unwrap();
    let storage = policy_table(
        &mut ids,
        "mv_storage",
        true,
        novarocks_connector_types::ConnectorReadSelector::SnapshotId(7),
    );
    let projection = project_public_mv_storage(
        storage,
        &TableIdentity::new("iceberg", DATABASE, "public_mv"),
        &[SqlViewColumn {
            name: "total".into(),
            value_type: FunctionValueType::new(DataType::Int64, false),
        }],
        &["amount".to_owned()],
        7,
    )
    .unwrap();
    let sql = "SELECT total FROM iceberg.fixture.public_mv";
    let step = SqlCapturedCatalogPreparation::try_new(
        *parse_query(sql),
        Some("iceberg"),
        DATABASE,
        SqlCompileControl::unbounded(),
    )
    .unwrap();
    let fact = CatalogRelationFact::resolved(&step.needs()[0], projection).unwrap();
    let catalog = step
        .continue_catalog(Box::from([fact]))
        .unwrap()
        .capture(&[])
        .unwrap();
    let read = analyze(
        crate::fixtures::without_builtins(),
        sql,
        catalog.provider(),
        SqlCompileControl::unbounded(),
    )
    .unwrap();
    assert!(
        read.analysis_facts().output_columns[0]
            .value_type
            .nullable()
    );
}

#[test]
fn materialized_view_policy_effects_do_not_change_definition_lineage() {
    use novarocks_connector_types::{ConnectorIdentity, ConnectorReadSelector};
    use novarocks_sql::compiler::{
        CatalogRelationFact, RelationPolicyFacts, SelectedPolicy, SqlCapturedCatalogPreparation,
        analyze_mv_policy_input,
    };
    let caller = ConnectorIdentity::new("alice", vec![]).unwrap();
    let reader = ConnectorIdentity::new("policy_reader", vec![]).unwrap();
    let sql = "SELECT amount FROM iceberg.fixture.orders";
    let authors = installed![Numeric, Temporal, Conversion, Value];
    let mut ids = novarocks_sql::binding::SqlTableBindingAllocator::new_unique().unwrap();
    let table = policy_table(&mut ids, "orders", false, ConnectorReadSelector::Current);
    let groups = policy_table(&mut ids, "permitted", false, ConnectorReadSelector::Current);
    let overlay = policy_table(
        &mut ids,
        "orders",
        false,
        ConnectorReadSelector::SnapshotId(7),
    );
    for (filter, volatile, subquery) in [
        ("region IS NOT NULL AND random() IS NOT NULL", true, false),
        (
            "region IS NOT NULL AND CURRENT_DATE IS NOT NULL",
            false,
            false,
        ),
        (
            "region IS NOT NULL AND CURRENT_USER IS NOT NULL",
            false,
            false,
        ),
        (
            "region IS NOT NULL AND EXISTS (SELECT 1 FROM permitted)",
            false,
            true,
        ),
    ] {
        let subject = CheckSubject::Explicit(caller.clone());
        let step = SqlCapturedCatalogPreparation::try_new(
            *parse_query(sql),
            Some("iceberg"),
            DATABASE,
            SqlCompileControl::unbounded(),
        )
        .unwrap()
        .with_policy_subject(subject.clone());
        let mut table_fact =
            CatalogRelationFact::resolved(&step.needs()[0], table.clone()).unwrap();
        table_fact.request_read_policies(caller.clone());
        let step = step.continue_catalog(Box::from([table_fact])).unwrap();
        let fact = CatalogRelationFact::policies(
            &step.needs()[0],
            RelationPolicyFacts {
                filters: vec![SelectedPolicy {
                    sql: filter.into(),
                    subject: Some(reader.clone()),
                }],
                masks: [(
                    "amount".into(),
                    SelectedPolicy {
                        sql: "NULL".into(),
                        subject: None,
                    },
                )]
                .into(),
                ..Default::default()
            },
        );
        let mut step = step.continue_catalog(Box::from([fact])).unwrap();
        while !step.needs().is_empty() {
            let [need] = step.needs() else {
                panic!("expected one policy subquery")
            };
            assert_eq!(need.relation().table, "permitted");
            let answer = if need.policy_request().is_some() {
                CatalogRelationFact::policies(need, Default::default())
            } else {
                let mut answer = CatalogRelationFact::resolved(need, groups.clone()).unwrap();
                answer.request_read_policies(caller.clone());
                answer
            };
            step = step.continue_catalog(Box::from([answer])).unwrap();
        }
        let declaration = step.capture_definition().unwrap();
        let mut execution = step.capture(&[]).unwrap();
        execution.set_policy_time(Some(StatementTimeEnvironment {
            locale: novarocks_scalar_types::TemporalLocale::English,
            start: StatementStartUtc::try_new(1_704_067_200, 0).unwrap(),
            zone: TimeZoneKey::parse("UTC").unwrap(),
        }));
        let context = SqlMvRefreshAnalysisContext {
            query: parse_query(sql),
            current_database: DATABASE.into(),
            catalog: &declaration,
            functions: authors.metadata(),
            sealed_functions: authors.clone(),
            constant_policy: sql_fixture_constant_policy(),
            control: SqlCompileControl::unbounded(),
            subject,
        };
        let policy = analyze_mv_policy_input(SqlMvRefreshAnalysisContext {
            query: parse_query(sql),
            current_database: DATABASE.into(),
            catalog: &execution,
            functions: authors.metadata(),
            sealed_functions: authors.clone(),
            constant_policy: sql_fixture_constant_policy(),
            control: SqlCompileControl::unbounded(),
            subject: context.subject.clone(),
        })
        .unwrap();
        assert_eq!(policy.non_deterministic, volatile, "{filter}");
        assert_eq!(policy.simple_scan, !subquery && !volatile, "{filter}");
        if subquery {
            assert_eq!(
                policy.bindings,
                [novarocks_sql::planning::catalog::table_binding_id(&groups)]
            );
        } else {
            assert!(policy.bindings.is_empty());
        }
        for (who, column) in [(&caller, "amount"), (&reader, "region")] {
            assert!(policy.access.iter().any(|record| {
                record.context.subject == CheckSubject::Explicit(who.clone())
                    && record
                        .relation()
                        .is_some_and(|r| r.columns.iter().eq([column]))
            }));
        }
        // Activation reparses generated SQL with new offsets and a query-local
        // binding. Its guard still reads the original column as policy_reader.
        let generated = "SELECT q.amount FROM (SELECT amount FROM iceberg.fixture.orders) AS q";
        let generated_step = SqlCapturedCatalogPreparation::try_new(
            *parse_query(generated),
            Some("iceberg"),
            DATABASE,
            SqlCompileControl::unbounded(),
        )
        .unwrap();
        let generated_fact =
            CatalogRelationFact::resolved(&generated_step.needs()[0], overlay.clone()).unwrap();
        let mut catalog = generated_step
            .continue_catalog(Box::from([generated_fact]))
            .unwrap()
            .capture(&[])
            .unwrap();
        catalog.inherit_policies(&execution).unwrap();
        let generated_policy = analyze_mv_policy_input(SqlMvRefreshAnalysisContext {
            query: parse_query(generated),
            current_database: DATABASE.into(),
            catalog: &catalog,
            functions: authors.metadata(),
            sealed_functions: authors.clone(),
            constant_policy: sql_fixture_constant_policy(),
            control: SqlCompileControl::unbounded(),
            subject: CheckSubject::Statement,
        })
        .unwrap();
        assert_eq!(generated_policy.non_deterministic, volatile);
        assert_eq!(generated_policy.bindings, policy.bindings);
        assert!(generated_policy.access.iter().any(|record| {
            record.context.subject == CheckSubject::Explicit(reader.clone())
                && record
                    .relation()
                    .is_some_and(|r| r.columns.iter().eq(["region"]))
        }));
        let declaration = analyze_mv_refresh_input(context).unwrap();
        assert!(
            !declaration.refresh_input.analysis_facts().output_columns[0]
                .value_type
                .nullable()
        );
        assert_eq!(
            declaration
                .refresh_input
                .create_persistence_facts()
                .unwrap()
                .relation_occurrences()
                .len(),
            1
        );
    }
}
