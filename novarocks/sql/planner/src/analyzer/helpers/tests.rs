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

//! Exercise literal extraction and type checks on individual AST nodes.

use arrow::datatypes::{DataType, TimeUnit};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use crate::analyze_error::AnalyzeErrorKind;

use super::{eval_const_i64, sql_type_to_arrow, sql_type_to_value_type};

fn expr_display_name(expr: &novarocks_sql_parser::ast::Expr) -> String {
    super::expr_display_name(expr, crate::optimizer::test_optimizer_control()).unwrap()
}

fn parse_select_expr(sql: &str) -> novarocks_sql_parser::ast::Expr {
    let query = &novarocks_sql_parser::parser::parse_query(sql).expect("parse SQL");
    let novarocks_sql_parser::ast::SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select body");
    };
    let [novarocks_sql_parser::ast::SelectItem::SingleColumn(projection_column)] =
        select.projection.as_slice()
    else {
        panic!("expected unnamed expr");
    };
    assert!(projection_column.alias.is_none(), "anonymous projection");
    let expr = &projection_column.expression;
    expr.clone()
}

#[test]
fn ast_const_i64_accepts_parser_integer_spellings_and_checked_arithmetic() {
    for (source, expected) in [
        ("-9223372036854775808", i64::MIN),
        ("-0x8000_0000_0000_0000", i64::MIN),
        ("9223372036854775807", i64::MAX),
        ("-9223372036854775807 - 1", i64::MIN),
        ("-(2 + 3) * 2 / 3 % 2", -1),
    ] {
        let expression = parse_select_expr(&format!("SELECT {source}"));
        assert_eq!(eval_const_i64(&expression).unwrap(), expected, "{source}");
    }
    assert!(novarocks_sql_parser::parser::parse_query("SELECT 9223372036854775808").is_err());
}

#[test]
fn ast_const_i64_rejects_overflow_at_the_failing_operation() {
    for source in [
        "-(-9223372036854775808)",
        "9223372036854775807 + 1",
        "-9223372036854775808 - 1",
        "9223372036854775807 * 2",
        "-9223372036854775808 / -1",
        "-9223372036854775808 % -1",
    ] {
        let expression = parse_select_expr(&format!("SELECT {source}"));
        let error = eval_const_i64(&expression).unwrap_err();
        assert_eq!(
            error.kind(),
            AnalyzeErrorKind::NumericOutOfRange,
            "{source}"
        );
        assert_eq!(error.span(), Some(expression.span()), "{source}");
    }
    let expression = parse_select_expr("SELECT (9223372036854775807 + 1) - 1");
    let novarocks_sql_parser::ast::Expr::Binary(outer) = &expression else {
        panic!("expected subtraction");
    };
    let error = eval_const_i64(&expression).unwrap_err();
    assert_eq!(error.kind(), AnalyzeErrorKind::NumericOutOfRange);
    assert_eq!(error.span(), Some(outer.left.span()));
}

#[test]
fn ast_const_i64_preserves_unsupported_operand_and_zero_divisor_errors() {
    for source in ["+1", "1.0", "CAST(1 AS BIGINT)", "abs(1)"] {
        let expression = parse_select_expr(&format!("SELECT {source}"));
        let error = eval_const_i64(&expression).unwrap_err();
        assert_eq!(error.kind(), AnalyzeErrorKind::InvalidLiteral, "{source}");
        assert_eq!(error.span(), Some(expression.span()), "{source}");
    }
    for (source, operator) in [("1 / 0", "Divide"), ("1 % 0", "Modulo")] {
        let expression = parse_select_expr(&format!("SELECT {source}"));
        let error = eval_const_i64(&expression).unwrap_err();
        assert_eq!(error.kind(), AnalyzeErrorKind::InvalidArgument, "{source}");
        assert_eq!(error.span(), Some(expression.span()), "{source}");
        assert_eq!(
            error.message(),
            format!("unsupported operator in constant expression: {operator}")
        );
    }
}

fn parse_cast_type(sql: &str) -> novarocks_sql_parser::ast::TypeName {
    let query = &novarocks_sql_parser::parser::parse_query(sql).expect("parse SQL");
    let novarocks_sql_parser::ast::SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select body");
    };
    let [novarocks_sql_parser::ast::SelectItem::SingleColumn(projection_column)] =
        select.projection.as_slice()
    else {
        panic!("expected native cast expression");
    };
    assert!(projection_column.alias.is_none(), "anonymous projection");
    let novarocks_sql_parser::ast::Expr::Cast(cast) = &projection_column.expression else {
        panic!("expected native cast expression");
    };
    cast.data_type.clone()
}

#[test]
fn logical_display_preserves_original_adjacent_group_names_and_projection_contract() {
    // Independent strings from the existing adjacent-pair parser/display
    // contract cover even and odd tails, nested operators and operands.
    for (sql, expected) in [
        ("SELECT TRUE AND FALSE", "TRUE AND FALSE"),
        (
            "SELECT TRUE AND FALSE AND NULL",
            "(TRUE AND FALSE) AND NULL",
        ),
        (
            "SELECT TRUE AND FALSE AND NULL AND TRUE",
            "(TRUE AND FALSE) AND (NULL AND TRUE)",
        ),
        (
            "SELECT TRUE AND FALSE AND NULL AND TRUE AND FALSE",
            "((TRUE AND FALSE) AND (NULL AND TRUE)) AND FALSE",
        ),
        (
            "SELECT TRUE OR FALSE OR NULL OR TRUE OR FALSE",
            "((TRUE OR FALSE) OR (NULL OR TRUE)) OR FALSE",
        ),
        (
            "SELECT TRUE AND (FALSE OR NULL) AND TRUE",
            "(TRUE AND (FALSE OR NULL)) AND TRUE",
        ),
        (
            "SELECT 1 = 10 AND 2 = 20 AND 3 = 30",
            "((1 = 10) AND (2 = 20)) AND (3 = 30)",
        ),
    ] {
        let expression = parse_select_expr(sql);
        assert_eq!(expr_display_name(&expression), expected, "{sql}");
        let query = &novarocks_sql_parser::parser::parse_query(sql).unwrap();
        let (resolved, _, _) = crate::analyzer::analyze(
            sql_catalog![Value],
            query,
            &crate::planning::catalog::PlannerMemoryCatalog::default(),
            "default",
        )
        .unwrap();
        let crate::analysis::QueryBody::Select(select) = resolved.body else {
            panic!("resolved select")
        };
        assert_eq!(select.projection[0].output_name, expected, "{sql}");
    }
}

#[test]
fn expr_display_name_formats_distinct_function_args_recursively() {
    let expr = parse_select_expr("SELECT ARRAY_AGG(DISTINCT score > 0)");
    assert_eq!(expr_display_name(&expr), "array_agg(DISTINCT score > 0)");
}

#[test]
fn expr_display_name_lowercases_nested_function_names() {
    let expr = parse_select_expr("SELECT array_min(ARRAY_AGG(col_boolean))");
    assert_eq!(
        expr_display_name(&expr),
        "array_min(array_agg(col_boolean))"
    );
}

#[test]
fn sql_type_to_arrow_requires_the_supported_timestamp_declaration() {
    let standard = parse_cast_type("SELECT CAST(NULL AS TIMESTAMP(6))");
    assert_eq!(
        sql_type_to_arrow(&standard).expect("type"),
        DataType::Timestamp(TimeUnit::Microsecond, None)
    );
    let retired = parse_cast_type("SELECT CAST(NULL AS DATETIME_NS)");
    let error = sql_type_to_arrow(&retired).unwrap_err();
    assert_eq!(
        error.kind(),
        crate::analyze_error::AnalyzeErrorKind::TypeMismatch
    );
    assert_eq!(error.span(), Some(retired.span));
}

#[test]
fn sql_decimal_type_producer_preserves_supported_precision_and_scale() {
    for (type_name, expected) in [
        ("DECIMAL", DataType::Decimal128(38, 0)),
        ("DECIMAL(9,0)", DataType::Decimal128(9, 0)),
        ("DECIMAL(18,0)", DataType::Decimal128(18, 0)),
        ("DECIMAL(38,38)", DataType::Decimal128(38, 38)),
        ("DECIMAL(9,9)", DataType::Decimal128(9, 9)),
        ("DECIMAL(18,18)", DataType::Decimal128(18, 18)),
    ] {
        let target = parse_cast_type(&format!("SELECT CAST(NULL AS {type_name})"));
        assert_eq!(sql_type_to_arrow(&target).unwrap(), expected, "{type_name}");
    }
}

#[test]
fn sql_decimal_type_producer_rejects_invalid_and_wrapping_parameters_at_type_span() {
    for type_name in [
        "DECIMAL(0,0)",
        "DECIMAL(39,0)",
        "DECIMAL(77,0)",
        "DECIMAL(10,11)",
        "DECIMAL(294,0)",
        "DECIMAL(38,256)",
        "DECIMAL32(9,0)",
        "DECIMAL32(10,0)",
        "DECIMAL64(18,0)",
        "DECIMAL64(19,0)",
        "DECIMAL128(38,0)",
        "DECIMAL128(39,0)",
        "DEC(60,2)",
        "NUMERIC(76,76)",
        "DECIMAL(10,2,3)",
    ] {
        let target = parse_cast_type(&format!("SELECT CAST(NULL AS {type_name})"));
        let error =
            sql_type_to_arrow(&target).expect_err("invalid decimal type must fail before binding");
        assert_eq!(error.span(), Some(target.span), "{type_name}: {error}");
    }
    // Numeric type parameters accept integer tokens. Fractions are syntax
    // errors whose rejected span must identify source within this CAST.
    const FRACTIONAL_SOURCE: &str = "SELECT CAST(NULL AS DECIMAL(1.5,0))";
    let error = novarocks_sql_parser::parser::parse_query(FRACTIONAL_SOURCE)
        .expect_err("fractional type parameters have no final AST representation");
    let novarocks_sql_parser::ParserError::Parse(
        novarocks_sql_parser::ParseError::UnexpectedToken { span, .. },
    ) = error
    else {
        panic!("fractional parameter must be a syntax rejection, got {error:?}");
    };
    let cast_start = FRACTIONAL_SOURCE.find("CAST").unwrap();
    assert!(!span.is_empty());
    assert!(span.start() >= cast_start && span.end() <= FRACTIONAL_SOURCE.len());
    // Signed parameters are already rejected by the parser.
    for type_name in ["DECIMAL(-1,0)", "DECIMAL(10,-1)"] {
        assert!(
            novarocks_sql_parser::parser::parse_query(&format!("SELECT CAST(NULL AS {type_name})"))
                .is_err(),
            "{type_name}"
        );
    }
}

#[test]
fn sql_decimal_type_producer_preserves_nested_cast_carriers() {
    let target = parse_cast_type(
        "SELECT CAST(NULL AS ROW(a ARRAY(DECIMAL(38,2)),m MAP(INTEGER,DECIMAL(38,4))))",
    );
    let DataType::Struct(fields) = sql_type_to_arrow(&target).unwrap() else {
        panic!("expected STRUCT");
    };
    let DataType::List(item) = fields[0].data_type() else {
        panic!("expected ARRAY");
    };
    assert_eq!(item.data_type(), &DataType::Decimal128(38, 2));
    let DataType::Map(entries, _) = fields[1].data_type() else {
        panic!("expected MAP");
    };
    let DataType::Struct(entries) = entries.data_type() else {
        panic!("expected MAP key/value fields");
    };
    assert_eq!(entries[0].data_type(), &DataType::Int32);
    assert_eq!(entries[1].data_type(), &DataType::Decimal128(38, 4));
}

#[test]
fn sql_type_to_value_type_preserves_nominal_variant() {
    let data_type = parse_cast_type("SELECT CAST(NULL AS VARIANT)");
    let value = sql_type_to_value_type(
        &data_type,
        true,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    assert_eq!(value.data_type(), &DataType::LargeBinary);
    assert_eq!(
        value.logical_type(),
        novarocks_scalar_types::ValueLogicalType::Variant
    );
    assert!(value.nullable());
}

#[test]
fn expr_display_name_preserves_ordered_array_argument_path_and_sort_keys() {
    let expr = parse_select_expr("SELECT array_agg(t.name ORDER BY name, subject DESC)");
    assert_eq!(
        expr_display_name(&expr),
        "array_agg(t.name ORDER BY name ASC, subject DESC)"
    );
}

#[test]
fn expr_display_name_normalizes_double_quoted_strings_to_single_quotes() {
    let expr = parse_select_expr("SELECT array_agg('中国' ORDER BY 1, id)");
    assert_eq!(
        expr_display_name(&expr),
        "array_agg('中国' ORDER BY id ASC)"
    );
}

#[test]
fn expr_display_name_normalizes_array_literal_string_quotes() {
    let expr = parse_select_expr("SELECT array_agg(DISTINCT ARRAY[JSON_OBJECT('k': 1)])");
    assert_eq!(
        expr_display_name(&expr),
        "array_agg(DISTINCT [JSON_OBJECT(KEY 'k' VALUE 1 NULL ON NULL WITHOUT UNIQUE KEYS)])"
    );
}

#[test]
fn expr_display_name_formats_map_constructor_like_starrocks() {
    let expr = parse_select_expr("SELECT array_agg(map(2, 3))");
    assert_eq!(expr_display_name(&expr), "array_agg(map{2:3})");
}

#[test]
fn expr_display_name_parenthesizes_is_not_null_inner_binary_expr() {
    let expr = parse_select_expr("SELECT count_if((v4 + v4) is not null)");
    assert_eq!(expr_display_name(&expr), "count_if((v4 + v4) IS NOT NULL)");
}

#[test]
fn expr_display_name_formats_array_agg_distinct_like_starrocks() {
    let expr = parse_select_expr("SELECT array_agg_distinct(name ORDER BY 1 ASC)");
    assert_eq!(
        expr_display_name(&expr),
        "array_agg(DISTINCT name ORDER BY name ASC)"
    );
}

#[test]
fn expr_display_name_formats_in_subquery_like_starrocks() {
    let expr = parse_select_expr("SELECT ai_1 IN (SELECT ai_1 FROM db.array_test t)");
    assert_eq!(
        expr_display_name(&expr),
        "ai_1 IN (((SELECT ai_1 FROM db.array_test AS t)))"
    );
}

#[test]
fn expr_display_name_preserves_lambda_field_paths() {
    let expr = parse_select_expr("SELECT array_sortby((x) -> x.item, x)");
    assert_eq!(expr_display_name(&expr), "array_sortby(x -> x.item, x)");
}

#[test]
fn expr_display_name_strips_table_qualifier_for_compound_identifier() {
    // MySQL / StarRocks convention: `SELECT t.col` displays as `col`.
    // The qualifier exists for name resolution, not for the result
    // header. `expr_display_name_preserve_path` is the variant that
    // keeps the dotted chain when the caller needs the full path.
    let expr = parse_select_expr("SELECT c13.a");
    assert_eq!(expr_display_name(&expr), "a");
}

#[test]
fn expr_display_name_preserves_struct_field_paths_inside_function_args() {
    let expr = parse_select_expr("SELECT cast(percentile_approx_weighted(c13.a, c1, 0.5) as int)");
    assert_eq!(
        expr_display_name(&expr),
        "CAST((percentile_approx_weighted(c13.a, c1, 0.5)) AS INT)"
    );
}

#[test]
fn expr_display_name_canonicalizes_top_level_integer_cast_types() {
    let int_expr = parse_select_expr("SELECT CAST(NULL AS INT)");
    let tinyint_expr = parse_select_expr("SELECT CAST(NULL AS TINYINT)");
    let bigint_expr = parse_select_expr("SELECT CAST(NULL AS bigint)");

    assert_eq!(expr_display_name(&int_expr), "CAST(NULL AS INT)");
    assert_eq!(expr_display_name(&tinyint_expr), "CAST(NULL AS TINYINT)");
    assert_eq!(expr_display_name(&bigint_expr), "CAST(NULL AS BIGINT)");
}

#[test]
fn expr_display_name_preserves_legacy_typeof_cast_spelling() {
    let scalar_expr = parse_select_expr(
        "SELECT typeof(CAST(1 AS tinyint), CAST(1 AS smallint), CAST(1 AS bigint))",
    );
    let nested_expr =
        parse_select_expr("SELECT typeof(greatest(CAST(100 AS int), CAST(200 AS bigint)))");

    assert_eq!(
        expr_display_name(&scalar_expr),
        "typeof(CAST(1 AS tinyint), CAST(1 AS smallint), CAST(1 AS bigint))"
    );
    assert_eq!(
        expr_display_name(&nested_expr),
        "typeof(greatest(CAST(100 AS INT), CAST(200 AS bigint)))"
    );
}

#[test]
fn expr_display_name_keeps_json_struct_field_widths_but_canonicalizes_other_structs() {
    let json_expr = parse_select_expr(
        "SELECT CAST(json_parse('[1,2,3]') AS ROW(col1 INT, col2 ARRAY<INT>, col3 ROW(nested TINYINT)))",
    );
    let row_expr = parse_select_expr(
        "SELECT CAST(row(1, 2, 3) AS ROW(col1 INT, col2 ARRAY<INT>, col3 ROW(nested TINYINT)))",
    );

    assert_eq!(
        expr_display_name(&json_expr),
        "CAST((json_parse('[1,2,3]')) AS struct<col1 int(11), col2 array<int(11)>, \
             col3 struct<nested tinyint(4)>>)"
    );
    assert_eq!(
        expr_display_name(&row_expr),
        "CAST((row(1, 2, 3)) AS struct<col1 INT, col2 ARRAY<INT>, \
             col3 struct<nested TINYINT>>)"
    );
}
#[test]
fn final_row_and_datetime_nodes_preserve_anonymity_and_exact_temporal_declarations() {
    use novarocks_scalar_types::{TemporalPrecision, TemporalType, ValueKind, ValueLogicalType};
    use novarocks_sql_parser::{Span, ast, build};
    let control = crate::compiler::SqlCompileControl::unbounded();
    let row = build::row_type(vec![ast::RowDataTypeField {
        name: None,
        data_type: build::simple_type("JSON"),
        span: Span::new(4, 8),
    }]);
    let value = super::sql_type_to_value_type(&row, true, &control).unwrap();
    let ValueKind::Struct(fields) = value.value_type().kind() else {
        panic!("row")
    };
    assert_eq!(fields[0].row_name(), None);
    assert!(matches!(
        fields[0].value_type().kind(),
        ValueKind::Nominal(ValueLogicalType::Json)
    ));
    for (syntax, expected) in [
        ("TIME", TemporalType::Time(TemporalPrecision::DEFAULT)),
        (
            "TIME(6)",
            TemporalType::Time(TemporalPrecision::MICROSECONDS),
        ),
        (
            "TIMESTAMP",
            TemporalType::Timestamp(TemporalPrecision::DEFAULT),
        ),
        (
            "TIMESTAMP(6)",
            TemporalType::Timestamp(TemporalPrecision::MICROSECONDS),
        ),
        (
            "TIMESTAMP(9)",
            TemporalType::Timestamp(TemporalPrecision::NANOSECONDS),
        ),
        (
            "TIME(4) WITH TIME ZONE",
            TemporalType::TimeWithTimeZone(TemporalPrecision::new(4).unwrap()),
        ),
        (
            "TIMESTAMP(12) WITH TIME ZONE",
            TemporalType::TimestampWithTimeZone(TemporalPrecision::PICOSECONDS),
        ),
    ] {
        let ty = parse_cast_type(&format!("SELECT CAST(NULL AS {syntax})"));
        let value = super::sql_type_to_value_type(&ty, false, &control).unwrap();
        assert_eq!(value.value_type().temporal(), Some(expected), "{syntax}");
        assert_eq!(value.data_type(), &expected.carrier(), "{syntax}");
        assert!(!value.nullable());
    }
    for parameter in [
        build::numeric_parameter(13),
        build::type_parameter(build::simple_type("BIGINT")),
    ] {
        let ty = ast::TypeName {
            kind: ast::TypeKind::DateTime(ast::DateTimeDataType {
                kind: ast::DateTimeType::Timestamp,
                with_time_zone: false,
                precision: Some(ast::AstBox::new(parameter)),
            }),
            span: Span::new(0, 12),
        };
        let error = super::sql_type_to_value_type(&ty, false, &control).unwrap_err();
        assert_eq!(
            error.kind(),
            crate::analyze_error::AnalyzeErrorKind::TypeMismatch
        );
        assert_eq!(error.span(), Some(ty.span));
    }
}

#[test]
fn final_unsupported_type_and_literal_facts_reject_before_catalog_discovery() {
    use crate::analyze_error::AnalyzeErrorKind;
    use novarocks_sql_parser::{Span, ast, build};
    struct NoLookup;
    impl crate::catalog::PlannerTableProvider for NoLookup {
        fn resolve_table_for_analysis(
            &self,
            _: Option<&str>,
            _: &str,
            _: &str,
        ) -> Result<crate::catalog::ResolvedAnalyzerTable, String> {
            panic!("unsupported typed syntax must precede catalog lookup");
        }
    }
    let span = Span::new(20, 80);
    let explicit = ast::TypeName {
        kind: ast::TypeKind::ExplicitArray(ast::ExplicitArrayDataType {
            element: ast::AstBox::new(build::simple_type("INTEGER")),
            length: ast::ArrayLength {
                spelling: "9999999999999999999999999999999999999999999999999".into(),
                span,
            },
        }),
        span,
    };
    let unsupported_types = vec![
        explicit.clone(),
        build::type_name(
            build::ident("ARRAY", false),
            vec![build::type_parameter(explicit)],
        ),
    ];
    let mut expressions = unsupported_types
        .into_iter()
        .map(|ty| build::cast(build::null(), ty))
        .collect::<Vec<_>>();
    for type_name in ["mystery", "\"DATE\""] {
        expressions.push(ast::Expr::Literal(ast::Literal {
            kind: ast::LiteralKind::Generic(ast::GenericLiteral {
                type_name: type_name.into(),
                value: "1".into(),
            }),
            span,
        }));
    }
    for expression in expressions {
        let query =
            &mut novarocks_sql_parser::parser::parse_query("SELECT NULL FROM missing_type_input")
                .unwrap();
        let ast::SetExpr::Select(select) = query.body.as_mut() else {
            panic!("select")
        };
        let expected = match &expression {
            ast::Expr::Literal(ast::Literal {
                kind: ast::LiteralKind::Generic(_),
                ..
            }) => AnalyzeErrorKind::TypeMismatch,
            _ => AnalyzeErrorKind::UnsupportedExpression,
        };
        select.projection[0] = novarocks_sql_parser::build::item(expression, None);
        let error = crate::analyzer::analyze(sql_catalog![Identity], query, &NoLookup, "default")
            .unwrap_err();
        assert_eq!(error.kind(), expected);
        assert_eq!(error.span(), Some(span));
    }
}

/// Counts checkpoints and refuses once `limit` of them were accepted.
struct CountingControl {
    accepted: AtomicUsize,
    limit: usize,
}

impl novarocks_scalar_types::PureCompileControl for CountingControl {
    fn checkpoint(
        &self,
        _: novarocks_scalar_types::CompilePhase,
        _: u32,
    ) -> Result<(), novarocks_scalar_types::CompileControlError> {
        if self.accepted.load(Relaxed) == self.limit {
            return Err(novarocks_scalar_types::CompileControlError::Cancelled);
        }
        self.accepted.fetch_add(1, Relaxed);
        Ok(())
    }
}

#[test]
fn deep_display_names_take_linear_work_and_can_be_cancelled() {
    fn display(depth: usize, limit: usize) -> (Result<String, String>, usize) {
        let expr = parse_select_expr(&format!("SELECT 1{}", " + 1".repeat(depth)));
        let control = CountingControl {
            accepted: AtomicUsize::new(0),
            limit,
        };
        let result = super::expr_display_name(&expr, &control).map_err(|error| error.to_string());
        (result, control.accepted.into_inner())
    }

    let (half, half_steps) = display(10_000, usize::MAX);
    let (full, full_steps) = display(20_000, usize::MAX);
    assert_eq!(
        half.unwrap(),
        format!("{}1{} + 1", "(".repeat(9_999), " + 1)".repeat(9_999))
    );
    assert!(full.is_ok());
    assert!(
        full_steps * 2 <= half_steps * 5,
        "{half_steps} checkpoints at 10,000 levels, {full_steps} at 20,000"
    );

    let (cancelled, steps) = display(20_000, half_steps / 2);
    assert!(cancelled.is_err());
    assert_eq!(steps, half_steps / 2);
}

#[test]
fn logical_display_names_pair_neighbours_until_two_groups_remain() {
    for (count, expected) in [
        (2, "a AND a"),
        (3, "(a AND a) AND a"),
        (4, "(a AND a) AND (a AND a)"),
        (5, "((a AND a) AND (a AND a)) AND a"),
        (7, "((a AND a) AND (a AND a)) AND ((a AND a) AND a)"),
    ] {
        let expr = parse_select_expr(&format!("SELECT {}", vec!["a"; count].join(" AND ")));
        assert_eq!(expr_display_name(&expr), expected);
    }
}
