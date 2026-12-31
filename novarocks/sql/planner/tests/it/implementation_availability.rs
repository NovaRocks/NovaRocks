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
use arrow::datatypes::{DataType, Field};

#[test]
fn approximate_aggregate_availability_uses_the_exact_selected_profile() {
    use novarocks_sql::{
        analyze_error::AnalyzeErrorKind,
        compiler::{SqlCompileError, SqlCompileProgressError},
    };
    use novarocks_sql_testkit::try_sql_source_with_declared_fields_in;

    let fields = [Field::new("k", DataType::Int64, false)];
    for sql in [
        "SELECT approx_distinct(k, DOUBLE '0.01') FROM t",
        "SELECT approx_distinct(ARRAY[k]) FROM t",
    ] {
        try_sql_source_with_declared_fields_in(installed![Collection, Aggregate], sql, &fields)
            .unwrap();
    }
    let weighted = try_sql_source_with_declared_fields_in(
        installed![Collection, Aggregate],
        "SELECT approx_percentile(k, 1, 0.5) FROM t",
        &fields,
    )
    .unwrap();
    let mut saw_selected = false;
    for fragment in weighted.plan().fragments().values() {
        for node in fragment.nodes().values() {
            if let novarocks_physical_plan::NodeKind::Aggregate { calls, .. } = &node.kind {
                for call in calls {
                    assert!(
                        call.binding
                            .function
                            .overload
                            .as_str()
                            .ends_with("(i64,f64,f64)->i64")
                    );
                    saw_selected = true;
                }
            }
        }
    }
    assert!(
        saw_selected,
        "the exact three-argument overload must be frozen"
    );
    try_sql_source_with_declared_fields_in(
        installed![Collection, Aggregate],
        "SELECT approx_percentile(DISTINCT k, 1, 0.5) FROM t",
        &fields,
    )
    .unwrap();
    let failure = try_sql_source_with_declared_fields_in(
        installed![Collection, Aggregate],
        "SELECT approx_percentile(k, 1, 0.5, 0.01) FROM t",
        &fields,
    )
    .unwrap_err();
    let SqlCompileProgressError::Compile(SqlCompileError::Analyze(error)) = failure else {
        panic!("expected typed four-argument percentile refusal: {failure:?}");
    };
    assert_eq!(error.kind(), AnalyzeErrorKind::UnavailableImplementation);
    assert!(
        error.message().contains("(i64,f64,f64,f64)->i64"),
        "{error}"
    );
}

#[test]
fn ordered_array_agg_keeps_sql_shape_validation_before_execution_admission() {
    use novarocks_sql::{
        analyze_error::AnalyzeErrorKind,
        compiler::{SqlCompileError, SqlCompileProgressError},
    };
    use novarocks_sql_testkit::try_sql_source_with_declared_fields_in;

    let fields = [Field::new("k", DataType::Int64, false)];
    try_sql_source_with_declared_fields_in(
        installed![Numeric, Aggregate],
        "SELECT array_agg(DISTINCT k ORDER BY k DESC) FROM t",
        &fields,
    )
    .unwrap();

    let refused = try_sql_source_with_declared_fields_in(
        installed![Numeric, Aggregate],
        "SELECT array_agg(DISTINCT k ORDER BY k + 1) FROM t",
        &fields,
    )
    .unwrap_err();
    let SqlCompileProgressError::Compile(SqlCompileError::Analyze(error)) = refused else {
        panic!("expected the original SQL DISTINCT/ORDER error");
    };
    assert_eq!(error.kind(), AnalyzeErrorKind::ExpressionNotInDistinct);
}

/// Whether a value can be compared for DISTINCT depends on its type alone, so
/// a column, a constructor and a cast of the same type get the same answer.
#[test]
fn distinct_admission_follows_the_value_type_not_its_expression() {
    use novarocks_sql::{
        analyze_error::AnalyzeErrorKind,
        compiler::{SqlCompileError, SqlCompileProgressError},
    };
    use novarocks_sql_testkit::try_sql_source_with_declared_fields_in;

    let entries = DataType::Struct(
        vec![
            Field::new("key", DataType::Int64, false),
            Field::new("value", DataType::Int64, true),
        ]
        .into(),
    );
    let map = DataType::Map(Field::new("entries", entries, false).into(), false);
    let fields = [
        Field::new("k", DataType::Int64, false),
        Field::new("m", map, true),
    ];
    let compile = |call: &str| {
        try_sql_source_with_declared_fields_in(
            installed![Numeric, Collection, Conversion, Aggregate],
            &format!("SELECT {call} FROM t"),
            &fields,
        )
    };
    let refused = |call: &str| {
        let failure = compile(call).unwrap_err();
        let SqlCompileProgressError::Compile(SqlCompileError::Analyze(error)) = failure else {
            panic!("{call}: expected an analysis failure, got {failure:?}");
        };
        error
    };

    for value in [
        "m",
        "MAP(ARRAY[k], ARRAY[k])",
        "CAST(MAP(ARRAY[k], ARRAY[k]) AS MAP(BIGINT, VARCHAR))",
        "UUID '12151fd2-7586-11e9-8f9e-2a86e4085a59'",
    ] {
        for aggregate in ["count", "array_agg"] {
            let call = format!("{aggregate}(DISTINCT {value})");
            compile(&call).unwrap_or_else(|error| panic!("{call}: {error:?}"));
        }
    }

    // Nested JSON has no DISTINCT key, so FE refuses it before placement.
    for (value, array_agg_kind) in [
        ("ARRAY[JSON '1']", AnalyzeErrorKind::InvalidArgument),
        (
            "ROW(k, JSON '1')",
            AnalyzeErrorKind::UnavailableImplementation,
        ),
        (
            "MAP(ARRAY[k], ARRAY[JSON '1'])",
            AnalyzeErrorKind::UnavailableImplementation,
        ),
    ] {
        for (aggregate, kind) in [
            ("count", AnalyzeErrorKind::UnavailableImplementation),
            ("array_agg", array_agg_kind),
        ] {
            let call = format!("{aggregate}(DISTINCT {value})");
            let error = refused(&call);
            assert_eq!(error.kind(), kind, "{call}: {error}");
        }
    }

    // MAP values can be compared for DISTINCT, but they have no order.
    let error = refused("array_agg(DISTINCT m ORDER BY m)");
    assert_eq!(error.kind(), AnalyzeErrorKind::TypeMismatch, "{error}");
    assert!(error.message().contains("orderable"), "{error}");
}

#[test]
fn row_min_publishes_a_nullable_row_with_the_original_field_type() {
    let fields = [Field::new("k", DataType::Int64, false)];
    let compiled = novarocks_sql_testkit::sql_source_with_declared_fields_in(
        installed![Collection, Aggregate],
        "SELECT min(ROW(k)) FROM t",
        &fields,
    );
    let result = &compiled.plan().result_port().unwrap().fields[0].ty;
    assert!(result.nullable());
    let DataType::Struct(fields) = result.data_type() else {
        panic!("expected a ROW")
    };
    assert_eq!(fields.len(), 1);
    assert_eq!(fields[0].data_type(), &DataType::Int64);
}

#[test]
fn actual_map_key_keeps_original_exact_binding_and_names_uninstalled_key_domain() {
    use novarocks_sql::{
        analyze_error::AnalyzeErrorKind,
        compiler::{SqlCompileError, SqlCompileProgressError},
    };
    use novarocks_sql_testkit::try_sql_source_with_declared_fields_in;

    let fields = [Field::new("k", DataType::Int64, false)];
    let source = try_sql_source_with_declared_fields_in(
        installed![Collection],
        "SELECT map(ARRAY[CAST(1 AS BIGINT), CAST(2 AS BIGINT)], ARRAY[10,20])[k] AS picked FROM t",
        &fields,
    )
    .unwrap();
    let output = source.original_public_result_declaration().unwrap();
    assert_eq!(output.fields()[0].ty.data_type(), &DataType::Int32);

    let array_keys = try_sql_source_with_declared_fields_in(
        installed![Collection],
        "SELECT map(ARRAY[ARRAY[k]], ARRAY[10]) AS candidate FROM t",
        &fields,
    )
    .unwrap();
    let schema = array_keys.original_public_result_declaration().unwrap();
    let key = schema.fields()[0]
        .ty
        .child_at(0)
        .expect("MAP key declaration");
    assert_eq!(key.child_at(0).unwrap().data_type(), &DataType::Int64);

    let failure = try_sql_source_with_declared_fields_in(
        installed![Collection],
        "SELECT map(ARRAY[ROW(k, JSON '{}')], ARRAY[10]) AS candidate FROM t",
        &fields,
    )
    .unwrap_err();
    let SqlCompileProgressError::Compile(SqlCompileError::Analyze(error)) = failure else {
        panic!("expected an exact MAP key domain refusal: {failure:?}");
    };
    assert_eq!(error.kind(), AnalyzeErrorKind::UnavailableImplementation);
    assert!(
        error
            .message()
            .contains("builtin.scalar/map/(list<any<K>>,list<any<V>>)->map<any<K>,any<V>>")
    );
}

#[test]
fn concat_array_widening_preserves_the_original_common_conversion_in_the_package() {
    use novarocks_expression_types::ExprKind;

    use novarocks_sql_testkit::try_sql_source_with_declared_fields_in;

    let fields = [
        Field::new("k", DataType::Int32, false),
        Field::new("v", DataType::Int64, true),
    ];
    let authored = try_sql_source_with_declared_fields_in(
        installed![Collection, Conversion],
        "SELECT concat(ARRAY[k, NULL], ARRAY[v]) AS items FROM t",
        &fields,
    )
    .unwrap();
    let schema = authored.original_public_result_declaration().unwrap();
    let result = &schema.fields()[0].ty;
    let item = result.child_at(0).expect("concat ARRAY result");
    assert_eq!(item.data_type(), &DataType::Int64);
    assert!(item.nullable());

    let mut found = false;
    for fragment in authored.plan().fragments().values() {
        for node in fragment.nodes().values() {
            let Some(unit) = &node.expressions else {
                continue;
            };
            for expression in unit.definitions() {
                let ExprKind::FunctionCall { function, args } = &expression.kind else {
                    continue;
                };
                if function.overload
                    != novarocks_functions::authoring::ExactPattern::Conversion(
                        novarocks_functions::value_conversion::Conversion::ArrayCommon,
                    )
                    .identity()
                    .unwrap()
                {
                    continue;
                }
                let source = unit.definition(args[0]).expect("original ARRAY operand");
                let Some(source_item) = source.ty.child_at(0) else {
                    continue;
                };
                if source_item.data_type() != &DataType::Int32 {
                    continue;
                }
                let converted_item = expression.ty.child_at(0).expect("converted ARRAY item");
                assert_eq!(converted_item.data_type(), &DataType::Int64);
                assert_eq!(expression.ty.nullable(), source.ty.nullable());
                found = true;
            }
        }
    }
    assert!(
        found,
        "the source ARRAY(INTEGER) uses the installed exact common coercion"
    );
}

mod fold_frontiers {
    use crate::fixtures::{analyze_table_free, optimize_table_free, session, table_parent};
    use crate::fold_observation::FoldProbe;
    use novarocks_sql::{
        analyze_error::AnalyzeErrorKind,
        compiler::{SqlCompileError, SqlCompileIntent},
        sql_mode::SqlSemanticSettings,
    };
    use std::sync::{Arc, atomic::Ordering};

    fn unavailable(error: SqlCompileError, expected: &str) {
        let SqlCompileError::Analyze(error) = error else {
            panic!("expected typed SQL analyze refusal: {error}");
        };
        assert_eq!(error.kind(), AnalyzeErrorKind::UnavailableImplementation);
        assert_eq!(
            error.code(),
            AnalyzeErrorKind::UnavailableImplementation
                .descriptor()
                .code
        );
        assert!(
            error.span().is_some(),
            "the parser-owned function span remains"
        );
        assert!(error.message().contains(expected), "{}", error.message());
        assert!(error.control_error().is_none());
    }

    fn analyze(
        authors: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
        sql: &str,
        probe: &Arc<FoldProbe>,
    ) -> Result<(), SqlCompileError> {
        analyze_table_free(
            sql,
            SqlCompileIntent::Query,
            session(Default::default(), true),
            authors,
            &probe.control(),
        )?
        .into_pending()?;
        Ok(())
    }

    #[test]
    fn collection_lambda_signatures_admit_each_installed_exact_overload() {
        let probe = Arc::new(FoldProbe::default());
        for sql in [
            "SELECT array_sort(ARRAY[3,1,2])",
            "SELECT array_sort(ARRAY[3,1,2], (x,y) -> 0)",
            "SELECT transform(ARRAY[1,2], x -> x + 1)",
            "SELECT filter(ARRAY[1,2], x -> x > 1)",
            "SELECT any_match(ARRAY[1,2], x -> x > 1)",
            "SELECT all_match(ARRAY[1,2], x -> x > 1)",
            "SELECT none_match(ARRAY[1,2], x -> x > 1)",
            "SELECT array_first(ARRAY[1])",
            "SELECT array_first(ARRAY[1,2], x -> x > 1)",
            "SELECT zip_with(ARRAY[1], ARRAY[2], (x,y) -> x+y+(3+4))",
            "SELECT map_zip_with(map(ARRAY[1], ARRAY[2]), map(ARRAY[1], ARRAY[3]), (k,l,r) -> l+r)",
            "SELECT map_filter(map(), (k,v) -> true)",
            "SELECT transform_values(map(ARRAY[1], ARRAY[2]), (k,v) -> k + v)",
            "SELECT transform_keys(map(ARRAY[1], ARRAY[2]), (k,v) -> v)",
        ] {
            analyze(installed![Numeric, Collection, Value], sql, &probe)
                .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        }
    }

    #[test]
    fn reverse_keeps_installed_string_and_array_overloads_distinct() {
        let probe = Arc::new(FoldProbe::default());
        analyze(
            installed![Text, Collection],
            "SELECT reverse('abc'), reverse(ARRAY[1,2])",
            &probe,
        )
        .unwrap();
    }

    #[test]
    fn distinct_aggregates_are_selected_only_from_supported_sql_calls() {
        let probe = Arc::new(FoldProbe::default());
        analyze(
            installed![Collection, Aggregate],
            "SELECT count(DISTINCT ROW(1, 2)), sum(DISTINCT 1), avg(DISTINCT 1)",
            &probe,
        )
        .unwrap();

        for (sql, expected) in [
            (
                "SELECT multi_distinct_count(1)",
                AnalyzeErrorKind::UnknownFunction,
            ),
            (
                "SELECT multi_distinct_sum(1) OVER ()",
                AnalyzeErrorKind::UnknownFunction,
            ),
            (
                "SELECT multi_distinct_avg(1)",
                AnalyzeErrorKind::UnknownFunction,
            ),
        ] {
            let error = analyze(installed![Aggregate], sql, &probe).unwrap_err();
            let SqlCompileError::Analyze(error) = error else {
                panic!("expected analysis error for {sql}: {error:?}");
            };
            assert_eq!(error.kind(), expected, "{sql}: {error}");
        }
    }

    #[test]
    fn e08s1_supported_over_and_invalid_regexp_data_are_not_evaluated_by_static_gate() {
        for sql in [
            "SELECT count(1) OVER ()",
            "SELECT count(DISTINCT 1) OVER ()",
            "SELECT sum(DISTINCT 1) OVER ()",
            "SELECT avg(DISTINCT 1) OVER ()",
            "SELECT max_by(1, 2) OVER ()",
            "SELECT min_by(1, 2) OVER ()",
            "SELECT row_number() OVER ()",
            "SELECT regexp_count('x', '[')",
        ] {
            let probe = Arc::new(FoldProbe::default());
            analyze(installed![Text, Window, Aggregate], sql, &probe).unwrap();
            assert!(probe.receipts.lock().unwrap().is_empty());
        }
    }

    const UNAUTHORED_ENVIRONMENT: &[(&str, &str)] = &[(
        "SELECT FROM_UNIXTIME(-(BIGINT '-1'))",
        "builtin.scalar/from_unixtime/",
    )];

    #[test]
    fn e08s1_fold_environment_exact_missing_authors_refuse_parent_before_children() {
        for &(sql, name) in UNAUTHORED_ENVIRONMENT {
            let probe = Arc::new(FoldProbe::default());
            let error = optimize_table_free(
                sql,
                session(Default::default(), true),
                installed![Numeric, Temporal],
                &probe.control(),
            )
            .unwrap_err();
            let SqlCompileError::Analyze(error) = error else {
                panic!("expected typed Unavailable: {error:?}");
            };
            assert_eq!(error.kind(), AnalyzeErrorKind::UnavailableImplementation);
            assert!(
                error.message().contains(name),
                "actual original overload: {error:?}"
            );
            assert!(
                probe.receipts.lock().unwrap().is_empty(),
                "parent admission precedes folding"
            );
        }
    }

    #[test]
    fn e08s1_logical_environment_exact_absent_source_is_named_with_original_span() {
        for &(sql, name) in UNAUTHORED_ENVIRONMENT {
            let probe = Arc::new(FoldProbe::default());
            let error = analyze_table_free(
                sql,
                SqlCompileIntent::LogicalOnly,
                session(Default::default(), true),
                installed![Numeric, Temporal],
                &probe.control(),
            )
            .err()
            .unwrap();
            unavailable(error, name);
            assert!(probe.receipts.lock().unwrap().is_empty());
        }
    }

    #[test]
    fn e08s1_logical_environment_exact_authored_raw_limit_keeps_original_logical_success() {
        {
            let probe = Arc::new(FoldProbe::default());
            let semantics = SqlSemanticSettings::default();
            analyze_table_free(
                "SELECT LISTAGG(REVERSE('abc')) WITHIN GROUP (ORDER BY 1)",
                SqlCompileIntent::LogicalOnly,
                session(semantics, true),
                installed![Text, Collection, Aggregate],
                &probe.control(),
            )
            .unwrap()
            .into_complete()
            .unwrap();
            assert!(probe.receipts.lock().unwrap().is_empty());
        }
    }

    #[test]
    fn e08s1_table_fold_parent_unavailable_precedes_real_argument_evaluation() {
        let probe = Arc::new(FoldProbe::default());
        let catalog = table_parent::source(table_parent::Outcome::Unavailable);
        let error = table_parent::optimize(&catalog, &probe).unwrap_err();
        let SqlCompileError::Analyze(error) = error else {
            panic!("typed original admission: {error:?}");
        };
        assert_eq!(error.kind(), AnalyzeErrorKind::UnavailableImplementation);
        let sources = catalog.sources.lock().unwrap();
        assert_eq!(sources.len(), 1, "one actual failing parent, no tail loan");
        assert!(error.message().contains(sources[0].overload.as_str()));
        assert_eq!(catalog.calls.load(Ordering::Relaxed), 1);
        assert!(
            probe.receipts.lock().unwrap().is_empty(),
            "unavailable Table parent precedes its real child"
        );
    }

    #[test]
    fn sql_presence_candidate_invalid_pattern_is_not_prepared_or_evaluated_by_admission() {
        let probe = Arc::new(FoldProbe::default());
        analyze(
            installed![Text],
            "SELECT regexp_count('x', '[') AS n",
            &probe,
        )
        .unwrap();
        analyze(
            installed![Text],
            "SELECT regexp_count('x', t.pattern) AS n FROM (SELECT '[' AS pattern) t",
            &probe,
        )
        .unwrap();
        assert!(probe.receipts.lock().unwrap().is_empty());
    }
}

#[test]
fn aggregate_windows_use_exact_owner_and_original_modifiers() {
    use novarocks_physical_plan::{AggregatePhase, NodeKind};
    use novarocks_scalar_types::ValueLogicalType;
    use novarocks_sql::{
        analyze_error::AnalyzeErrorKind,
        compiler::{SqlCompileError, SqlCompileProgressError},
    };
    use novarocks_sql_testkit::try_sql_source_with_declared_fields_in;

    let fields = [
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8View, true),
        Field::new("b", DataType::Boolean, true),
        Field::new("x", DataType::Float64, true),
    ];
    for sql in [
        "SELECT bool_and(b ORDER BY k) OVER (ORDER BY k) FROM t",
        "SELECT count_if(b) OVER (ORDER BY k), bool_and(b) OVER (ORDER BY k), every(b) OVER (ORDER BY k) FROM t",
        "SELECT count_if(DISTINCT b) OVER (ORDER BY k), count(DISTINCT v ORDER BY k) OVER () FROM t",
        "SELECT var_pop(x) OVER (ORDER BY k), stddev_pop(x) OVER (ORDER BY k) FROM t",
        "SELECT min(v) OVER (ORDER BY k), array_agg(v ORDER BY k) OVER (ORDER BY k) FROM t",
        "SELECT array_agg(DISTINCT v ORDER BY v) OVER (ORDER BY k) FROM t",
        "SELECT array_agg(DISTINCT v ORDER BY k) OVER (ORDER BY k) FROM t",
        "SELECT listagg(DISTINCT v, '|') WITHIN GROUP (ORDER BY v) OVER (ORDER BY k) FROM t",
        "SELECT listagg(DISTINCT v, '|') WITHIN GROUP (ORDER BY k) OVER (ORDER BY k) FROM t",
        "SELECT min(k, 2) OVER (ORDER BY k), max(x, k) OVER (ORDER BY k) FROM t",
        "SELECT any_value(v) OVER (ORDER BY k), arbitrary(v) OVER (ORDER BY k) FROM t",
        "SELECT arbitrary(DISTINCT JSON '1') OVER (ORDER BY k) FROM t",
    ] {
        try_sql_source_with_declared_fields_in(installed![Aggregate], sql, &fields)
            .unwrap_or_else(|failure| panic!("{sql}: {failure:?}"));
    }

    for (expression, expected) in [
        ("every(DISTINCT b ORDER BY k)", vec![DataType::Boolean]),
        ("bool_and(DISTINCT b)", vec![DataType::Boolean]),
        ("bool_or(DISTINCT b)", vec![DataType::Boolean]),
        ("min(DISTINCT k ORDER BY x)", vec![DataType::Int64]),
        ("max(DISTINCT x)", vec![DataType::Float64]),
        (
            "min_by(DISTINCT x, k)",
            vec![DataType::Float64, DataType::Int64],
        ),
        (
            "max_by(DISTINCT b, k ORDER BY x DESC)",
            vec![DataType::Boolean, DataType::Int64],
        ),
        ("var_samp(DISTINCT k ORDER BY x)", vec![DataType::Int64]),
        ("stddev(DISTINCT x)", vec![DataType::Float64]),
        ("covar_pop(DISTINCT k,k)", vec![DataType::Float32; 2]),
        ("corr(DISTINCT k,x)", vec![DataType::Float64; 2]),
        ("any_value(DISTINCT v)", vec![DataType::Utf8View]),
        ("arbitrary(DISTINCT v)", vec![DataType::Utf8View]),
    ] {
        let sql = format!("SELECT {expression} OVER (ORDER BY k) FROM t");
        let source = try_sql_source_with_declared_fields_in(installed![Aggregate], &sql, &fields)
            .unwrap_or_else(|failure| panic!("{sql}: {failure:?}"));
        let (fragment, node, window) = source
            .plan()
            .fragments()
            .values()
            .flat_map(|fragment| fragment.nodes().values().map(move |node| (fragment, node)))
            .find_map(|(fragment, node)| match &node.kind {
                NodeKind::Window(window) => Some((fragment, node, window)),
                _ => None,
            })
            .expect("aggregate window");
        let [call] = window.calls.as_ref() else {
            panic!("one aggregate call")
        };
        assert!(call.distinct);
        assert!(call.order_by.is_empty());
        assert_eq!(window.order_by.len(), 1);
        assert_eq!(
            call.aggregate_binding.as_ref().unwrap().phase,
            AggregatePhase::Single
        );
        assert_eq!(call.arguments.len(), expected.len());
        for (arg, ty) in call.arguments.iter().zip(expected) {
            assert_eq!(
                fragment
                    .root_expression(node.id, *arg)
                    .unwrap()
                    .ty
                    .data_type(),
                &ty
            );
        }
    }

    for (name, arg, input_type, output_type) in [
        ("sum", "x", DataType::Float64, DataType::Float64),
        ("avg", "x", DataType::Float64, DataType::Float64),
        (
            "sum",
            "CAST(k AS REAL)",
            DataType::Float32,
            DataType::Float32,
        ),
        (
            "avg",
            "CAST(k AS REAL)",
            DataType::Float32,
            DataType::Float32,
        ),
        (
            "sum",
            "CAST(k AS DECIMAL(10,2))",
            DataType::Decimal128(10, 2),
            DataType::Decimal128(38, 2),
        ),
        (
            "avg",
            "CAST(k AS DECIMAL(10,2))",
            DataType::Decimal128(10, 2),
            DataType::Decimal128(10, 2),
        ),
    ] {
        let sql = format!("SELECT {name}(DISTINCT {arg} ORDER BY k) OVER (ORDER BY k) FROM t");
        let source =
            try_sql_source_with_declared_fields_in(installed![Aggregate], &sql, &fields).unwrap();
        let (fragment, node, window) = source
            .plan()
            .fragments()
            .values()
            .flat_map(|f| f.nodes().values().map(move |n| (f, n)))
            .find_map(|(f, n)| match &n.kind {
                NodeKind::Window(window) => Some((f, n, window)),
                _ => None,
            })
            .unwrap();
        let [call] = window.calls.as_ref() else {
            panic!("one numeric window")
        };
        assert_eq!(
            call.binding.function_id.as_str(),
            format!("builtin.aggregate/{name}/v1")
        );
        assert!(call.distinct);
        assert!(call.order_by.is_empty());
        let [argument] = call.arguments.as_ref() else {
            panic!("one numeric argument")
        };
        assert_eq!(
            fragment
                .root_expression(node.id, *argument)
                .unwrap()
                .ty
                .data_type(),
            &input_type
        );
        assert_eq!(call.binding.result_type.data_type(), &output_type);
        assert_eq!(window.order_by.len(), 1);
        assert_eq!(
            call.aggregate_binding.as_ref().unwrap().phase,
            AggregatePhase::Single
        );
    }

    let json_distinct = try_sql_source_with_declared_fields_in(
        installed![Aggregate],
        r#"SELECT array_agg(DISTINCT JSON '{"x":1}') OVER (ORDER BY k) FROM t"#,
        &fields,
    )
    .unwrap();
    let (fragment, node, window) = json_distinct
        .plan()
        .fragments()
        .values()
        .flat_map(|fragment| fragment.nodes().values().map(move |node| (fragment, node)))
        .find_map(|(fragment, node)| match &node.kind {
            NodeKind::Window(window) => Some((fragment, node, window)),
            _ => None,
        })
        .expect("the exact aggregate is lowered as a window call");
    let [call] = window.calls.as_ref() else {
        panic!("expected the original DISTINCT window call");
    };
    let [argument] = call.arguments.as_ref() else {
        panic!("expected the original scalar JSON argument");
    };
    assert_eq!(
        call.binding.function_id.as_str(),
        "builtin.aggregate/array_agg/v1"
    );
    assert!(call.distinct);
    assert!(call.order_by.is_empty());
    assert_eq!(window.order_by.len(), 1);
    assert_eq!(
        call.aggregate_binding.as_ref().unwrap().phase,
        AggregatePhase::Single
    );
    let input = fragment.root_expression(node.id, *argument).unwrap();
    assert_eq!(input.ty.data_type(), &DataType::LargeBinary);
    assert_eq!(input.ty.logical_type(), ValueLogicalType::Json);

    for (sql, kind, overload) in [
        (
            "SELECT array_agg(DISTINCT v ORDER BY JSON '1') OVER () FROM t",
            AnalyzeErrorKind::TypeMismatch,
            "",
        ),
        (
            "SELECT var_pop(DISTINCT b) OVER () FROM t",
            AnalyzeErrorKind::UnknownFunction,
            "",
        ),
        (
            "SELECT corr(DISTINCT b,k) OVER () FROM t",
            AnalyzeErrorKind::UnknownFunction,
            "",
        ),
        (
            "SELECT map_agg(k, v) OVER (ORDER BY k) FROM t",
            AnalyzeErrorKind::UnavailableImplementation,
            "map_agg",
        ),
        (
            "SELECT min(DISTINCT k, 2) OVER (ORDER BY k) FROM t",
            AnalyzeErrorKind::UnavailableImplementation,
            "min",
        ),
        (
            "SELECT arbitrary(v ORDER BY k) OVER () FROM t",
            AnalyzeErrorKind::UnavailableImplementation,
            "arbitrary",
        ),
        (
            "SELECT arbitrary(DISTINCT approx_set(k)) OVER () FROM t",
            AnalyzeErrorKind::TypeMismatch,
            "",
        ),
        (
            "SELECT count_if(DISTINCT v) FROM t",
            AnalyzeErrorKind::UnknownFunction,
            "",
        ),
        (
            "SELECT array_agg(DISTINCT v ORDER BY k) FROM t",
            AnalyzeErrorKind::ExpressionNotInDistinct,
            "",
        ),
        (
            "SELECT listagg(DISTINCT v, '|') WITHIN GROUP (ORDER BY k) FROM t",
            AnalyzeErrorKind::ExpressionNotInDistinct,
            "",
        ),
    ] {
        let failure = try_sql_source_with_declared_fields_in(installed![Aggregate], sql, &fields)
            .unwrap_err();
        let SqlCompileProgressError::Compile(SqlCompileError::Analyze(error)) = failure else {
            panic!("expected typed analysis failure for {sql}: {failure:?}");
        };
        assert_eq!(error.kind(), kind, "{sql}: {error}");
        assert!(error.message().contains(overload), "{sql}: {error}");
    }
}

#[test]
fn mixed_window_freezes_one_node_with_independent_function_order_roots() {
    use novarocks_physical_plan::{AggregatePhase, NodeKind, NullOrdering, SortDirection};
    use novarocks_sql_testkit::try_sql_source_with_declared_fields_in;
    use std::sync::Arc;

    let list = DataType::List(Arc::new(Field::new("item", DataType::Int32, true)));
    let fields = [
        Field::new("p", DataType::Int64, false),
        Field::new("k", DataType::Int32, false),
        Field::new("v", DataType::Utf8, true),
        Field::new("a", list, true),
    ];
    let source = try_sql_source_with_declared_fields_in(
        installed![Numeric, Collection, Window, Aggregate],
        "SELECT min_by(v,k) OVER (PARTITION BY p ORDER BY k), \
         lag(a,1,ARRAY[-k]) OVER (PARTITION BY p ORDER BY k), \
         array_agg(DISTINCT v ORDER BY -k DESC NULLS FIRST) OVER (PARTITION BY p ORDER BY k) FROM t",
        &fields,
    )
    .unwrap();
    let windows = source
        .plan()
        .fragments()
        .values()
        .flat_map(|fragment| fragment.nodes().values())
        .filter_map(|node| match &node.kind {
            NodeKind::Window(window) => Some(window),
            _ => None,
        })
        .collect::<Vec<_>>();
    let [window] = windows.as_slice() else {
        panic!("expected all three calls in one Window node");
    };
    assert_eq!(window.calls.len(), 3);
    let array = window
        .calls
        .iter()
        .find(|call| call.binding.function_id.as_str() == "builtin.aggregate/array_agg/v1")
        .unwrap();
    let [value] = array.arguments.as_ref() else {
        panic!("exactly one logical aggregate argument");
    };
    let [key] = array.order_by.as_ref() else {
        panic!("one independently bound function order key");
    };
    assert!(array.distinct);
    assert_ne!(*value, key.expr);
    let state = array.aggregate_binding.as_ref().unwrap();
    assert_eq!(state.phase, AggregatePhase::Single);
    assert!(
        state.merge_state.is_none(),
        "a Single aggregate with separate ORDER channels has no merge state"
    );
    assert_eq!(key.direction, SortDirection::Descending);
    assert_eq!(key.null_ordering, NullOrdering::First);
}

#[test]
fn ordinary_visibility_and_lambda_diagnostics_preserve_the_original_source() {
    use novarocks_sql::{
        analyze_error::AnalyzeErrorKind::{UnknownColumn, UnknownFunction, UnsupportedExpression},
        compiler::{SqlCompileError, SqlCompileProgressError},
    };
    use novarocks_sql_testkit::try_sql_source_with_declared_fields_in;
    for (expr, kind, start, end) in [
        ("assert_true(TRUE)", UnknownFunction, 7, 24),
        ("assert_true(TRUE) OVER ()", UnsupportedExpression, 7, 32),
        ("assert_true(missing_col,x -> x)", UnknownColumn, 19, 30),
        ("not_registered(missing_col,x -> x)", UnknownColumn, 22, 33),
        (
            "not_registered(x -> missing_body, missing_col)",
            UnknownColumn,
            41,
            52,
        ),
        (
            "not_registered(first_bad, x -> x, second_bad)",
            UnknownColumn,
            22,
            31,
        ),
        (
            "not_registered(ARRAY[1], x -> missing_body)",
            UnknownFunction,
            7,
            50,
        ),
        ("not_registered(x -> missing_body)", UnknownFunction, 7, 40),
        ("not_registered(1) WHERE false", UnknownFunction, 7, 24),
        (
            "not_registered(transform(ARRAY[1], x -> missing_inner), y -> y)",
            UnknownColumn,
            47,
            60,
        ),
        ("max_n(missing_col, x -> x)", UnknownColumn, 13, 24),
        ("max_n(1, 2)", UnknownFunction, 7, 18),
        ("cosh()", UnsupportedExpression, 7, 13),
        ("version()", UnsupportedExpression, 7, 16),
        ("json_extract(1)", UnknownFunction, 7, 22),
    ] {
        let sql = format!("SELECT {expr}");
        let Err(SqlCompileProgressError::Compile(SqlCompileError::Analyze(error))) =
            try_sql_source_with_declared_fields_in(
                installed![Numeric, Text, Json, System, Aggregate, Collection],
                &sql,
                &[],
            )
        else {
            panic!("expected analysis failure for {sql}")
        };
        assert_eq!(error.kind(), kind, "{sql}: {error}");
        assert_eq!(
            error.span(),
            Some(novarocks_sql_parser::Span::new(start, end)),
            "{sql}"
        );
    }
}

#[test]
fn bitwise_and_checksum_windows_freeze_exact_single_overload_and_suffix_frame() {
    use novarocks_physical_plan::{AggregatePhase, NodeKind, NullOrdering, SortDirection};
    use novarocks_scalar_types::{WindowBound, WindowFrameUnits};
    use novarocks_sql_testkit::try_sql_source_with_declared_fields_in;

    let fields = [
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, true),
    ];
    for name in [
        "bitwise_and_agg",
        "bitwise_or_agg",
        "bitwise_xor_agg",
        "checksum",
    ] {
        let sql = format!(
            "SELECT {name}(DISTINCT v ORDER BY k DESC) OVER (
            ORDER BY k ASC NULLS LAST ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM t"
        );
        let source = try_sql_source_with_declared_fields_in(installed![Aggregate], &sql, &fields)
            .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        let window = source
            .plan()
            .fragments()
            .values()
            .flat_map(|fragment| fragment.nodes().values())
            .find_map(|node| match &node.kind {
                NodeKind::Window(window) => Some(window),
                _ => None,
            })
            .expect("window node");
        let [call] = window.calls.as_ref() else {
            panic!("one window call");
        };
        let state = call.aggregate_binding.as_ref().unwrap();
        assert_eq!(state.phase, AggregatePhase::Single);
        assert_eq!(
            call.binding.function_id.as_str(),
            format!("builtin.aggregate/{name}/v1")
        );
        assert_eq!(call.binding.function_id, state.function.function_id);
        assert_eq!(call.binding.overload, state.function.overload);
        assert!(call.distinct);
        assert_eq!(call.arguments.len(), 1);
        assert!(call.order_by.is_empty());
        let [key] = window.order_by.as_ref() else {
            panic!("one OVER key");
        };
        assert_eq!(key.direction, SortDirection::Ascending);
        assert_eq!(key.null_ordering, NullOrdering::Last);
        let frame = call.frame.as_ref().unwrap();
        assert_eq!(frame.units, WindowFrameUnits::Rows);
        assert_eq!(frame.start, WindowBound::CurrentRow);
        assert_eq!(frame.end, WindowBound::UnboundedFollowing);
    }
}
