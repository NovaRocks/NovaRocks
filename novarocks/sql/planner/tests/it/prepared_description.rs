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

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_catalog_types::schema::ColumnDef;
use novarocks_connector_types::{ConnectorReadSelector, ConnectorTablePlanningFacts};
use novarocks_functions::ConstantValue;
use novarocks_scalar_types::{CompilePhase, FunctionValueType, ValueLogicalType};
use novarocks_sql::analyze_error::AnalyzeErrorKind;
use novarocks_sql::binding::SqlTableBindingAllocator;
use novarocks_sql::compiler::{
    CatalogQualifications, CatalogRelationFact, SqlCapturedCatalogPreparation, SqlCompileControl,
    SqlCompileError, SqlConstantExpressionSite, SqlExpressionConstant, SqlExpressionConstants,
    SqlPreparedDescription, SqlPreparedParameters, SqlWriteAssignmentSite, SqlWriteAssignments,
};
use novarocks_sql::planning::catalog::{ConnectorReadTableFacts, materialize_connector_read_table};
use novarocks_sql::sql_mode::SqlSemanticSettings;

fn describe(
    authors: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
    assignments: Option<&SqlWriteAssignments>,
) -> Result<SqlPreparedDescription, SqlCompileError> {
    describe_with_materialized_constants(authors, sql, assignments, None)
}

#[test]
fn table_changes_describe_refuses_an_unbound_selector() {
    let query = novarocks_sql_testkit::parse_query(
        "SELECT * FROM TABLE(ice.system.table_changes('fixture', 'events', ?, 2))",
    );
    let parameters = SqlPreparedParameters::describe_query(&query);
    let mut session = super::fixtures::session(SqlSemanticSettings::default(), false);
    session.current_catalog = Some("ice".into());
    let capture = SqlCapturedCatalogPreparation::try_new_description(
        *query,
        &parameters,
        &session,
        SqlCompileControl::unbounded(),
        super::table_changes::qualifications("iceberg"),
    )
    .unwrap();
    let authors = crate::fixtures::without_builtins();
    let Err(SqlCompileError::Analyze(error)) = capture.prepare_description_table_changes(
        &parameters,
        novarocks_sql::compiler::SqlFunctionCatalog::snapshot(authors.metadata()),
        authors,
        novarocks_sql_testkit::sql_fixture_constant_policy(),
    ) else {
        panic!("describe requires actual table_changes selectors");
    };
    assert_eq!(error.kind(), AnalyzeErrorKind::UnsupportedQueryShape);
    assert_eq!(error.span(), Some(parameters.positions()[0]));
}

fn describe_with_materialized_constants(
    authors: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
    assignments: Option<&SqlWriteAssignments>,
    materialized_constants: Option<SqlExpressionConstants>,
) -> Result<SqlPreparedDescription, SqlCompileError> {
    let (preparation, parameters, session) = capture(sql)?;
    let functions = novarocks_sql::compiler::SqlFunctionCatalog::snapshot_with_execution(
        authors.metadata(),
        authors.clone(),
    );
    preparation.describe(
        &parameters,
        &session,
        functions.as_ref(),
        novarocks_sql_testkit::sql_fixture_constant_policy(),
        assignments,
        materialized_constants,
    )
}

fn capture(
    sql: &str,
) -> Result<
    (
        SqlCapturedCatalogPreparation,
        SqlPreparedParameters,
        novarocks_sql::compiler::SqlSessionContext,
    ),
    SqlCompileError,
> {
    let query = novarocks_sql_testkit::parse_query(sql);
    let parameters = SqlPreparedParameters::describe_query(&query);
    let mut session = super::fixtures::session(SqlSemanticSettings::default(), false);
    session.current_catalog = Some("iceberg".into());
    let control = SqlCompileControl::unbounded();
    let mut preparation = SqlCapturedCatalogPreparation::try_new_description(
        *query,
        &parameters,
        &session,
        control,
        CatalogQualifications::default(),
    )?;
    let mut bindings = SqlTableBindingAllocator::new_unique().unwrap();
    while !preparation.needs().is_empty() {
        let facts = preparation
            .needs()
            .iter()
            .map(|need| {
                let relation = need.relation();
                if relation.table != "t" {
                    return CatalogRelationFact::missing(need, "Table does not exist").unwrap();
                }
                let table = materialize_connector_read_table(ConnectorReadTableFacts {
                    catalog: relation.catalog.clone(),
                    namespace: relation.namespace.clone(),
                    table: relation.table.clone(),
                    columns: vec![ColumnDef {
                        name: "x".into(),
                        data_type: DataType::Int64,
                        nullable: false,
                        write_default: None,
                        logical_type: None,
                    }],
                    iceberg_row_lineage_metadata_columns: Vec::new(),
                    schema: Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)])),
                    binding: bindings.allocate().unwrap(),
                    selector: ConnectorReadSelector::Current,
                    planning_facts: ConnectorTablePlanningFacts::empty(),
                })
                .unwrap()
                .into_resolved_table();
                CatalogRelationFact::resolved(need, table).unwrap()
            })
            .collect();
        preparation = preparation.continue_catalog(facts)?;
    }
    Ok((preparation, parameters, session))
}

#[test]
fn ctas_description_checks_original_definition_names_before_presentation() {
    let describe_ctas = |sql| {
        let (preparation, parameters, session) = capture(sql)?;
        preparation.describe_ctas_source(
            &parameters,
            &session,
            crate::fixtures::without_builtins().metadata(),
            novarocks_sql_testkit::sql_fixture_constant_policy(),
            None,
        )
    };
    let (preparation, parameters, session) = capture("SELECT CAST(? AS BIGINT), x FROM t").unwrap();
    let described = preparation
        .describe_ctas_source(
            &parameters,
            &session,
            crate::fixtures::without_builtins().metadata(),
            novarocks_sql_testkit::sql_fixture_constant_policy(),
            Some(&["renamed".into(), "second".into()]),
        )
        .unwrap();
    assert_eq!(described.columns[0].display_name(), "renamed");
    assert_eq!(described.columns[1].display_name(), "second");
    let described = describe_ctas("SELECT CAST(? AS BIGINT) AS id, x FROM t").unwrap();
    assert_eq!(described.parameters[0].data_type(), &DataType::Null);
    assert_eq!(described.columns[0].display_name(), "id");
    assert_eq!(
        described.columns[0].value_type.data_type(),
        &DataType::Int64
    );
    assert!(matches!(
        describe_ctas("SELECT CAST(? AS BIGINT), x FROM t"),
        Err(SqlCompileError::Analyze(error)) if error.kind() == AnalyzeErrorKind::MissingColumnName
    ));
    assert!(matches!(
        describe_ctas("SELECT CAST(? AS BIGINT) AS x, x FROM t"),
        Err(SqlCompileError::Analyze(error)) if error.kind() == AnalyzeErrorKind::DuplicateColumnName
    ));
}

#[test]
fn parameter_types_follow_the_selected_implicit_conversions() {
    let described = describe(
        installed![Numeric],
        "SELECT CAST(? AS BIGINT), ? + BIGINT '3', ? FROM t WHERE ? OFFSET ? LIMIT ?",
        None,
    )
    .unwrap();
    assert_eq!(
        described
            .parameters
            .iter()
            .map(FunctionValueType::data_type)
            .collect::<Vec<_>>(),
        [
            &DataType::Null,
            &DataType::Int64,
            &DataType::Null,
            &DataType::Boolean,
            &DataType::Int64,
            &DataType::Int64
        ],
    );
    assert_eq!(
        described.columns[0].value_type.data_type(),
        &DataType::Int64
    );
    assert_eq!(described.columns[2].value_type.data_type(), &DataType::Null);
}

#[test]
fn fetch_first_describes_its_count_as_a_bigint() {
    let described = describe(
        installed![Numeric],
        "SELECT x FROM t OFFSET ? ROWS FETCH NEXT ? ROWS ONLY",
        None,
    )
    .unwrap();
    assert_eq!(
        described
            .parameters
            .iter()
            .map(FunctionValueType::data_type)
            .collect::<Vec<_>>(),
        [&DataType::Int64, &DataType::Int64],
    );
}

#[test]
fn visible_columns_keep_direct_origin_and_only_their_own_output_alias() {
    let described = describe(
        installed![Numeric],
        r#"WITH q AS (SELECT x AS nested FROM t)
         SELECT q.nested, q.nested AS "é😀", q.*, q.nested + 1, CAST(q.nested AS BIGINT) FROM q"#,
        None,
    )
    .unwrap();
    let origin = TableIdentity::new("iceberg", "fixture", "t");
    assert_eq!(
        described
            .columns
            .iter()
            .map(|field| {
                (
                    field.display_name().into_owned(),
                    field.origin.as_deref(),
                    field.aliased,
                )
            })
            .collect::<Vec<_>>(),
        [
            ("nested".to_owned(), Some(&origin), false),
            ("é😀".to_owned(), Some(&origin), true),
            ("nested".to_owned(), Some(&origin), false),
            ("_col3".to_owned(), None, false),
            ("_col4".to_owned(), None, false),
        ],
    );
}

#[test]
fn merged_using_output_does_not_claim_one_input_table() {
    let described = describe(
        installed![Value],
        "SELECT x AS merged FROM t a JOIN t b USING (x)",
        None,
    )
    .unwrap();
    assert_eq!(described.columns[0].display_name(), "merged");
    assert!(described.columns[0].aliased);
    assert_eq!(described.columns[0].origin, None);
}

#[test]
fn widths_come_from_the_trino_type_even_when_the_arrow_carrier_differs() {
    let described = describe(installed![Conversion],
        "SELECT CAST(NULL AS CHAR(4)), CAST(NULL AS VARCHAR(4)), CAST(NULL AS DECIMAL(18, 4)), CAST(NULL AS DECIMAL(19, 4)), CAST(NULL AS TIMESTAMP(3) WITH TIME ZONE), CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE)",
        None,
    ).unwrap();
    assert_eq!(
        described.columns[4].value_type.data_type(),
        &DataType::FixedSizeBinary(14)
    );
    assert_eq!(
        described
            .columns
            .iter()
            .map(|column| column.trino_type_size())
            .collect::<Vec<_>>(),
        [0, 0, 8, 16, 8, 12],
    );
}

#[test]
fn write_source_assignment_checks_do_not_infer_a_parameter_type() {
    let control = SqlCompileControl::unbounded();
    let site = SqlWriteAssignmentSite::try_new(
        0,
        FunctionValueType::new(DataType::Int64, true),
        None,
        &control,
    )
    .unwrap();
    let sites = SqlWriteAssignments::try_new(Box::new([site]), &control).unwrap();
    let described = describe(installed![Collection], "SELECT ?", Some(&sites)).unwrap();
    assert_eq!(described.parameters[0].data_type(), &DataType::Null);
    assert_eq!(
        described.columns[0].value_type.data_type(),
        &DataType::Int64
    );
    for (sql, kind) in [
        ("SELECT x FROM missing", AnalyzeErrorKind::UnknownTable),
        ("SELECT missing FROM t", AnalyzeErrorKind::UnknownColumn),
        ("SELECT ARRAY[1]", AnalyzeErrorKind::TypeMismatch),
        ("SELECT 1, 2", AnalyzeErrorKind::TypeMismatch),
    ] {
        let error = describe(installed![Collection], sql, Some(&sites)).unwrap_err();
        let SqlCompileError::Analyze(error) = error else {
            panic!("{error:?}")
        };
        assert_eq!(error.kind(), kind, "{sql}: {error}");
    }
}

#[test]
fn write_source_description_retains_admitted_nominal_materialization() {
    let control = SqlCompileControl::unbounded();
    let ty = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        false,
        ValueLogicalType::Variant,
    )
    .unwrap();
    // Empty Parquet metadata followed by the Variant null primitive.
    let bytes = [4, 0, 0, 0, 0x11, 0, 0, 0];
    let value = ConstantValue::from_binary(
        Arc::new(Field::new("", DataType::LargeBinary, false)),
        ty.clone(),
        &bytes,
        novarocks_sql_testkit::sql_fixture_constant_policy(),
        CompilePhase::Validate,
        &control,
    )
    .unwrap();
    let constants = vec![SqlExpressionConstant::new(
        Vec::new(),
        SqlConstantExpressionSite::ValuesCell { row: 0, column: 0 },
        value,
    )]
    .into();
    let site = SqlWriteAssignmentSite::try_new(0, ty, None, &control).unwrap();
    let sites = SqlWriteAssignments::try_new(Box::new([site]), &control).unwrap();
    let description = describe_with_materialized_constants(
        crate::fixtures::without_builtins(),
        "VALUES (NULL)",
        Some(&sites),
        Some(constants),
    )
    .unwrap();
    let described = &description.columns[0];
    assert_eq!(
        described.value_type.logical_type(),
        ValueLogicalType::Variant
    );
    assert_eq!(described.value_type.data_type(), &DataType::LargeBinary);
}

#[test]
fn description_only_defers_the_type_of_the_original_unbound_min_parameter() {
    let described = describe(
        installed![Aggregate],
        "SELECT min(?) AS minimum FROM t",
        None,
    )
    .unwrap();
    assert_eq!(described.parameters.len(), 1);
    assert_eq!(described.parameters[0].data_type(), &DataType::Null);
    assert_eq!(described.columns[0].display_name(), "minimum");
    assert_eq!(described.columns[0].value_type.data_type(), &DataType::Null);

    let described = describe(
        installed![Aggregate],
        "SELECT min(CAST(? AS BIGINT)) AS minimum FROM t",
        None,
    )
    .unwrap();
    assert_eq!(described.parameters[0].data_type(), &DataType::Null);
    assert_eq!(
        described.columns[0].value_type.data_type(),
        &DataType::Int64
    );

    let Err(SqlCompileError::Analyze(actual_null)) =
        describe(installed![Aggregate], "SELECT min(NULL) FROM t", None)
    else {
        panic!("a real SQL NULL must take the completed type-domain check");
    };
    assert_eq!(
        actual_null.kind(),
        AnalyzeErrorKind::UnavailableImplementation
    );
    assert!(actual_null.message().contains("builtin.aggregate/min"));
    assert!(actual_null.span().is_some());
}

#[test]
fn prepared_execution_checks_actual_bound_values_after_unknown_description() {
    use novarocks_sql::compiler::{
        SqlCompileIntent, SqlCompileProgressError, SqlCompiler, SqlStatementInput,
    };
    use novarocks_sql_parser::parser::{parse_expression, parse_statement};

    let query = "SELECT min(?) AS minimum";
    let prepared = parse_statement(query).unwrap();
    let run = |actual: &str| {
        let parameters = SqlPreparedParameters::bind(
            &prepared,
            vec![parse_expression(actual).unwrap()],
            Arc::from(actual),
        )
        .unwrap();
        let control = SqlCompileControl::unbounded();
        let request = super::fixtures::plan_request(
            installed![Aggregate],
            SqlStatementInput::parsed_query(novarocks_sql_testkit::parse_query(query))
                .with_prepared_parameters(Arc::new(parameters)),
            SqlCompileIntent::Query,
            super::fixtures::session(SqlSemanticSettings::default(), false),
            &control,
        );
        SqlCompiler::start(request.try_into_completion()?, &control)?.into_complete()
    };
    let complete = run("BIGINT '7'").unwrap().into_plan();
    let result = complete.original_public_result_declaration().unwrap();
    assert_eq!(result.fields()[0].ty.data_type(), &DataType::Int64);

    let Err(SqlCompileProgressError::Compile(SqlCompileError::Analyze(actual_null))) = run("NULL")
    else {
        panic!("EXECUTE must apply the original selected profile to the actual NULL");
    };
    assert_eq!(
        actual_null.kind(),
        AnalyzeErrorKind::UnavailableImplementation
    );
    assert!(actual_null.message().contains("builtin.aggregate/min"));
}

#[test]
fn description_keeps_refusing_known_order_keys_with_an_unbound_payload() {
    let query = "SELECT array_agg(? ORDER BY x) AS items FROM t";
    let supported = describe(installed![Aggregate], query, None).unwrap();
    assert_eq!(supported.parameters.len(), 1);
    assert_eq!(supported.parameters[0].data_type(), &DataType::Null);

    let query = "SELECT array_agg(? ORDER BY JSON '{}') AS items FROM t";
    let Err(SqlCompileError::Analyze(error)) = describe(installed![Aggregate], query, None) else {
        panic!("an unbound payload cannot hide the distinct known ORDER-key carrier");
    };
    assert_eq!(error.kind(), AnalyzeErrorKind::UnavailableImplementation);
    assert!(error.message().contains("builtin.aggregate/array_agg"));
    assert!(error.span().is_some());
}

#[test]
fn unknown_table_version_is_refused_before_catalog_requests_are_published() {
    let query = novarocks_sql_testkit::parse_query("SELECT x FROM t FOR VERSION AS OF ?");
    let parameters = SqlPreparedParameters::describe_query(&query);
    let result = SqlCapturedCatalogPreparation::try_new_description(
        *query,
        &parameters,
        &super::fixtures::session(SqlSemanticSettings::default(), false),
        SqlCompileControl::unbounded(),
        CatalogQualifications::default(),
    );
    let Err(SqlCompileError::Analyze(error)) = result else {
        panic!("unknown version must be rejected before SchemaOnly capture");
    };
    assert_eq!(error.kind(), AnalyzeErrorKind::UnsupportedQueryShape);
    assert_eq!(error.span(), Some(parameters.positions()[0]));
}

#[test]
fn mutation_description_observes_original_assignment_root_after_valid_conversion() {
    let control = SqlCompileControl::unbounded();
    let assignments = |columns: &[(usize, DataType)]| {
        let sites = columns
            .iter()
            .map(|(ordinal, ty)| {
                SqlWriteAssignmentSite::try_new(
                    *ordinal,
                    FunctionValueType::new(ty.clone(), true),
                    None,
                    &control,
                )
                .unwrap()
            })
            .collect();
        SqlWriteAssignments::try_new(sites, &control)
            .unwrap()
            .for_mutation_description()
    };
    let write = assignments(&[
        (2, DataType::Int64),
        (3, DataType::Utf8),
        (4, DataType::Int64),
    ]);
    let described = describe(
        installed![Numeric, Value],
        "SELECT 3 AS identity, t.*, ? + BIGINT '1', (?), CAST(? AS BIGINT) FROM t WHERE x = ?",
        Some(&write),
    )
    .unwrap();
    assert_eq!(
        described
            .parameters
            .iter()
            .map(FunctionValueType::data_type)
            .collect::<Vec<_>>(),
        [
            &DataType::Int64,
            &DataType::Utf8,
            &DataType::Null,
            &DataType::Int64
        ],
    );

    let write = assignments(&[(1, DataType::Int64)]);
    assert!(matches!(
        describe(installed![Value], "SELECT t.*, 'x' FROM t", Some(&write)),
        Err(SqlCompileError::Analyze(error)) if error.kind() == AnalyzeErrorKind::TypeMismatch
    ));
}

#[test]
fn color_has_fixed_width_only_at_the_top_level() {
    let described = describe(
        installed![Conversion],
        "SELECT CAST(NULL AS COLOR), CAST(NULL AS ARRAY(COLOR))",
        None,
    )
    .unwrap();
    let [color, palette] = described.columns.as_slice() else {
        panic!("expected a scalar and an array");
    };
    assert_eq!(color.value_type.logical_type(), ValueLogicalType::Color);
    assert_eq!(color.trino_type_size(), 4);
    assert_eq!(palette.trino_type_size(), 0);
    assert_eq!(
        palette
            .value_type
            .value_type()
            .child_type_at(0)
            .unwrap()
            .domain(),
        Some(ValueLogicalType::Color)
    );
}

#[test]
fn exclude_columns_describes_the_projected_input() {
    let result=describe(crate::fixtures::without_builtins(),
    r#"SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1 "É", 2 "Keep", 3), DESCRIPTOR("é")))"#,None).unwrap();
    assert_eq!(result.columns.len(), 2);
    assert_eq!(result.columns[0].display_name(), "Keep");
    assert_eq!(result.columns[0].value_type.data_type(), &DataType::Int32);
    assert_eq!(result.columns[1].display_name(), "_col1");
}
