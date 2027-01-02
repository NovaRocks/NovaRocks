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

use novarocks_functions::testkit::{TextIdentity as Identity, bundle_metadata};
use novarocks_functions::{EngineFunctionCatalog, FunctionBundleContributor};
use novarocks_sql::analyze_error::{AnalyzeError, AnalyzeErrorKind};
use novarocks_sql::compiler::{SqlCompileControl, SqlCompileError, SqlPlannerTableSnapshot};
use novarocks_sql::planning::catalog::{PlannerMemoryCatalog, PlannerTableProvider};
use novarocks_sql::testkit::EmptyCatalog;
use novarocks_sql_parser::ast;
use novarocks_sql_parser::parser::parse_query;

use crate::fixtures::analyze_query;
use crate::fixtures::authors::{
    Aggregate, Collection, Json, Numeric, System, Temporal, Text, Value, Window,
};

fn analysis_error(
    query: ast::Query,
    catalog: &dyn PlannerTableProvider,
    functions: &EngineFunctionCatalog,
    control: SqlCompileControl,
) -> AnalyzeError {
    match analyze_query(
        query,
        &SqlPlannerTableSnapshot::new(catalog),
        functions,
        control,
    ) {
        Err(SqlCompileError::Analyze(error)) => error,
        Err(error) => panic!("expected an analysis error, got {error:?}"),
        Ok(_) => panic!("expected the analyzer to reject the query"),
    }
}

#[track_caller]
fn rejection(sql: &str, bundles: &[&dyn FunctionBundleContributor]) -> AnalyzeError {
    let query = parse_query(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    analysis_error(
        query,
        &EmptyCatalog,
        &bundle_metadata(bundles),
        SqlCompileControl::unbounded(),
    )
}

#[test]
fn typeof_parentheses_preserve_original_argument_refusals() {
    for sql in [
        "SELECT typeof(CAST(only_missing_child AS integer))",
        "SELECT typeof((CAST(only_missing_child AS integer)))",
        "SELECT typeof(((CAST(only_missing_child AS integer))))",
        "SELECT typeof(json_parse(only_missing_child))",
        "SELECT typeof((json_parse(only_missing_child)))",
    ] {
        let error = rejection(sql, &[&Value, &Json]);
        assert_eq!(
            error.kind(),
            AnalyzeErrorKind::UnknownColumn,
            "{sql}: {error}"
        );
    }
}

#[test]
fn auto_grouping_reports_the_output_or_clause_that_breaks_it() {
    let input = "FROM (VALUES (-1, 10), (1, 20)) AS t(a, b)";
    for (select, tail, kind, named) in [
        (
            "a + sum(b)",
            "",
            AnalyzeErrorKind::ExpressionNotAggregate,
            "a + sum(b)",
        ),
        (
            "abs(a), a + count(*)",
            "",
            AnalyzeErrorKind::ExpressionNotAggregate,
            "a + count(*)",
        ),
        (
            "abs(a), sum(b)",
            " HAVING a = 1",
            AnalyzeErrorKind::ExpressionNotAggregate,
            "a = 1",
        ),
        (
            "abs(a), sum(b)",
            " ORDER BY a",
            AnalyzeErrorKind::ExpressionNotAggregate,
            "a",
        ),
        (
            "b, row_number() OVER (ORDER BY a)",
            "",
            AnalyzeErrorKind::ExpressionNotScalar,
            "row_number() OVER (ORDER BY a)",
        ),
        (
            "a, grouping(a)",
            "",
            AnalyzeErrorKind::ExpressionNotScalar,
            "grouping(a)",
        ),
        (
            "sum(b) + (SELECT max(x) FROM (VALUES 1) u(x) WHERE x = a)",
            "",
            AnalyzeErrorKind::ExpressionNotAggregate,
            "",
        ),
    ] {
        let sql = format!("SELECT {select} {input} GROUP BY AUTO{tail}");
        let error = rejection(&sql, &[&Aggregate, &Numeric, &Value, &Window, &System]);
        assert_eq!(error.kind(), kind, "{sql}: {error}");
        if !named.is_empty() {
            let start = if tail.is_empty() {
                sql.find(named).unwrap()
            } else {
                sql.rfind(named).unwrap()
            };
            assert_eq!(
                error.span().map(|span| (span.start(), span.end())),
                Some((start, start + named.len())),
                "{sql}: {error}"
            );
        }
    }
    // Other elements next to AUTO stay unsupported.
    for group in ["a, AUTO", "AUTO, AUTO", "ROLLUP(a), AUTO"] {
        let error = rejection(
            &format!("SELECT a, count(*) {input} GROUP BY {group}"),
            &[&Aggregate, &Numeric, &Value],
        );
        assert_eq!(error.kind(), AnalyzeErrorKind::UnsupportedExpression);
    }
}

#[test]
fn computed_operand_diagnostics_keep_the_original_left_range_and_child_error_order() {
    use novarocks_sql_parser::Span;
    for (sql, kind, span, name) in [
        (
            "SELECT (1+2) + [1]",
            AnalyzeErrorKind::TypeMismatch,
            Span::new(7, 12),
            None,
        ),
        (
            "SELECT ((1+2)) + [1]",
            AnalyzeErrorKind::TypeMismatch,
            Span::new(7, 14),
            None,
        ),
        (
            "SELECT (TRUE OR FALSE) + [1]",
            AnalyzeErrorKind::TypeMismatch,
            Span::new(7, 22),
            None,
        ),
        (
            "SELECT (only_missing_left+1) + only_missing_right",
            AnalyzeErrorKind::UnknownColumn,
            Span::new(8, 25),
            Some("only_missing_left"),
        ),
        (
            "SELECT (1+2) + only_missing_right",
            AnalyzeErrorKind::UnknownColumn,
            Span::new(15, 33),
            Some("only_missing_right"),
        ),
        (
            "SELECT ([1]+1) + only_missing_right",
            AnalyzeErrorKind::TypeMismatch,
            Span::new(8, 11),
            None,
        ),
    ] {
        let error = rejection(sql, &[&Numeric, &Collection]);
        assert_eq!(error.kind(), kind, "{sql}: {error}");
        assert_eq!(error.span(), Some(span), "{sql}: {error}");
        if let Some(name) = name {
            assert!(error.message().contains(name), "{error}");
        }
    }
}

#[test]
fn string_syntax_accepts_its_profiles_and_rejects_the_rest() {
    for expression in [
        "overlay('abcd' PLACING 'xy' FROM 2)",
        "overlay('abcd' PLACING 'xy' FROM 2 FOR 1)",
        "ltrim('abcd', 'a')",
        "TRIM(TRAILING 'd' FROM CAST('abcd' AS CHAR(4)))",
    ] {
        analyze_query(
            parse_query(&format!("SELECT {expression}")).unwrap(),
            &SqlPlannerTableSnapshot::new(&EmptyCatalog),
            &bundle_metadata(&[&Text]),
            SqlCompileControl::unbounded(),
        )
        .unwrap_or_else(|error| panic!("{expression}: {error:?}"));
    }
    for expression in ["format()", "format('abc')"] {
        assert!(parse_query(&format!("SELECT {expression}")).is_err());
    }
    for expression in [
        "overlay('abcd' PLACING 'xy' FROM 'not a number')",
        "overlay('abcd' PLACING 7 FROM 1)",
        "\"$overlay\"('abcd', 'xy', 2)",
        "ltrim('abcd', 7)",
        "rtrim('abcd', 'x', 'y')",
        "trim(7 FROM 'abcd')",
        "translate('x', 'y')",
        "lower(7)",
        "length(7)",
        "substring('x', '1')",
        "char_length('xyz')",
        "initcap('xyz')",
    ] {
        let error = rejection(&format!("SELECT {expression}"), &[&Text]);
        assert_eq!(
            error.kind(),
            AnalyzeErrorKind::UnknownFunction,
            "{expression}: {error}"
        );
    }
    for expression in ["format(7, 'text')", "format(CAST('x' AS CHAR(1)), 'text')"] {
        let error = rejection(&format!("SELECT {expression}"), &[&Text]);
        assert_eq!(
            error.kind(),
            AnalyzeErrorKind::TypeMismatch,
            "{expression}: {error}"
        );
        assert!(
            error
                .message()
                .contains("Type of first argument to format() must be VARCHAR")
        );
    }
}

#[test]
fn assert_true_is_hidden_from_sql() {
    for sql in [
        "SELECT assert_true(TRUE)",
        "SELECT assert_true(FALSE, 'failure')",
    ] {
        let error = rejection(sql, &[&System]);
        assert_eq!(error.kind(), AnalyzeErrorKind::UnknownFunction, "{error}");
    }
}

#[test]
fn scalar_and_unknown_over_errors_remain_distinct() {
    let scalar = rejection("select abs(1) over ()", &[&Numeric]).to_string();
    assert!(scalar.contains("function abs is not supported with OVER clause"));

    let unknown = rejection("select sqlp8_unknown(1) over ()", &[&Numeric]).to_string();
    assert!(unknown.contains("Unknown function: sqlp8_unknown"));
}

#[test]
fn lambda_diagnostics_keep_non_scalar_bodies_and_scalar_modifiers_distinct() {
    use novarocks_sql::analyze_error::AnalyzeErrorKind as K;
    for (sql, expected) in [
        (
            "SELECT transform(ARRAY[1], x -> sum(x))",
            K::ExpressionNotScalar,
        ),
        (
            "SELECT transform(ARRAY[1], x -> row_number() OVER ())",
            K::ExpressionNotScalar,
        ),
        (
            "SELECT transform(ARRAY[1], x -> GROUPING(x))",
            K::ExpressionNotScalar,
        ),
        (
            "SELECT transform(ARRAY[1], x -> (SELECT 1))",
            K::UnsupportedExpression,
        ),
        ("SELECT transform(ARRAY[1], x -> missing)", K::UnknownColumn),
        (
            "SELECT transform(ARRAY[1], x -> x) OVER ()",
            K::UnsupportedExpression,
        ),
        (
            "SELECT transform(DISTINCT ARRAY[1], x -> x)",
            K::FunctionNotAggregate,
        ),
        (
            "SELECT transform(ARRAY[1], x -> x) FILTER (WHERE true)",
            K::FunctionNotAggregate,
        ),
    ] {
        let error = rejection(sql, &[&Collection, &Window, &Aggregate]);
        assert_eq!(error.kind(), expected, "{sql}: {error}");
        assert!(error.span().is_some(), "{sql}");
    }
}

#[test]
fn substring_and_substr_reject_wrong_arity_during_analysis() {
    for name in ["substring", "substr"] {
        let err = rejection(&format!("select {name}('x')"), &[&Text]).to_string();
        assert!(
            err.contains("no matching declared overload"),
            "{name}: {err}"
        );
    }
}

#[test]
fn unregistered_scalar_function_is_an_analyze_error() {
    let error = rejection("select sqlp7_not_a_function(1)", &[&Identity]);
    assert_eq!(error.code().as_str(), "sql.analyze.unknown_function");
    assert!(
        error.span().is_some(),
        "function AST span must be preserved"
    );
}

#[test]
fn ordinary_function_ast_enforces_substring_arity_binding() {
    let mut query = parse_query("select concat('x')").unwrap();
    let ast::SetExpr::Select(select) = query.body.as_mut() else {
        panic!("expected select");
    };
    let Some(ast::SelectItem::SingleColumn(projection_column)) = select.projection.first_mut()
    else {
        panic!("expected ordinary scalar function");
    };
    assert!(projection_column.alias.is_none(), "anonymous projection");
    let ast::Expr::FunctionCall(func) = &mut projection_column.expression else {
        panic!("expected ordinary scalar function");
    };
    func.name
        .parts
        .last_mut()
        .expect("expected scalar function name")
        .value = "substring".to_string();
    let err = analysis_error(
        query,
        &EmptyCatalog,
        &bundle_metadata(&[&Text]),
        SqlCompileControl::unbounded(),
    )
    .to_string();
    assert!(err.contains("no matching declared overload"), "{err}");
}

#[test]
fn date_arithmetic_refuses_integer_operands() {
    for sql in [
        "SELECT DATE '1999-01-01' + CAST(5 AS INTEGER)",
        "SELECT 5 + DATE '1999-01-01'",
        "SELECT DATE '1999-01-01' - 5",
    ] {
        let error = rejection(sql, &[&Numeric, &Temporal]).to_string();
        assert!(
            error.contains("does not accept")
                && error.contains("date")
                && error.contains("integer"),
            "{sql}: {error}"
        );
    }
}

#[test]
fn concat_array_incompatible_domain_fails_without_stringification() {
    for sql in [
        "SELECT concat(ARRAY['a'], map(ARRAY[1], ARRAY[2]))",
        "SELECT concat(ARRAY['a'], ARRAY[1])",
        "SELECT concat(ARRAY[1], ARRAY['a'])",
        "SELECT concat(ARRAY['a'], 1)",
        "SELECT concat(1, ARRAY['a'])",
    ] {
        let error = rejection(sql, &[&Text, &Collection]).to_string();
        assert_eq!(error, "no matching declared overload", "{sql}");
    }
    rejection("SELECT concat('a', ARRAY['b'], 'c')", &[&Text, &Collection]);
}

#[test]
fn named_arguments_and_processing_modes_refuse_before_ordinary_lookup() {
    let source = PlannerMemoryCatalog::default();
    let functions = bundle_metadata(&[&Identity]);
    let control = SqlCompileControl::unbounded();
    for (sql, expected) in [
        (
            "SELECT missing_function(named => missing_value) FROM missing_table",
            "named function arguments",
        ),
        (
            "SELECT RUNNING missing_function(missing_value) FROM missing_table",
            "processing modes",
        ),
    ] {
        let query = parse_query(sql).unwrap();
        let error = analysis_error(query, &source, &functions, control.clone());
        assert_eq!(error.kind(), AnalyzeErrorKind::UnsupportedExpression);
        assert!(error.to_string().contains(expected), "{sql}: {error}");
    }
}

#[test]
fn nullable_correlated_array_not_in_binds_both_operands() {
    let query = parse_query(
        "SELECT a FROM (VALUES (1,2)) t(a,b)
             WHERE ARRAY[a, CAST(NULL AS INTEGER)] NOT IN (
                 SELECT ARRAY[x,y] FROM (VALUES (1,2)) u(x,y) WHERE x = t.a
             )",
    )
    .unwrap();
    let catalog = PlannerMemoryCatalog::default();
    analyze_query(
        query,
        &SqlPlannerTableSnapshot::new(&catalog),
        &bundle_metadata(&[&Collection, &Value, &Aggregate, &Window, &Text]),
        SqlCompileControl::unbounded(),
    )
    .unwrap();
}

#[test]
fn nearest_reports_the_first_invalid_clause_at_its_original_location() {
    use AnalyzeErrorKind as K;
    let left = "SELECT * FROM (VALUES 1,3) t(k)";
    let right = "NEAREST (FROM (VALUES 1,2) q(k)";
    for (join, expression, tail, kind, location) in [
        (
            "NATURAL LEFT",
            "WHERE 1 MATCH NULL",
            "",
            K::UnsupportedQueryShape,
            "(VALUES 1,3)",
        ),
        (
            "RIGHT",
            "WHERE 1 MATCH NULL",
            "ON 1=1",
            K::TypeMismatch,
            "1 MATCH",
        ),
        (
            "RIGHT",
            "WHERE TRUE MATCH q.k <= t.k",
            "ON 1=1",
            K::InvalidColumnReference,
            "t.k",
        ),
        (
            "FULL",
            "WHERE t.k = 3 MATCH q.k <= t.k",
            "ON TRUE",
            K::InvalidColumnReference,
            "t.k = 3",
        ),
        (
            "RIGHT",
            "MATCH q.k <= 3",
            "ON TRUE",
            K::UnsupportedQueryShape,
            "(VALUES 1,3)",
        ),
        (
            "LEFT",
            "MATCH q.k <= 3",
            "USING (k)",
            K::UnsupportedQueryShape,
            "(VALUES 1,3)",
        ),
        (
            "INNER",
            "MATCH q.k <= 3",
            "ON 1=1",
            K::UnsupportedQueryShape,
            "=1",
        ),
        (
            "LEFT",
            "MATCH NULL",
            "ON TRUE",
            K::UnsupportedQueryShape,
            "NULL",
        ),
        ("LEFT", "MATCH 1", "ON TRUE", K::TypeMismatch, "1) ON"),
        (
            "LEFT",
            "MATCH q.k = t.k",
            "ON TRUE",
            K::UnsupportedQueryShape,
            "= t.k",
        ),
        (
            "LEFT",
            "MATCH q.k < q.k",
            "ON TRUE",
            K::UnsupportedQueryShape,
            "< q.k",
        ),
        (
            "LEFT",
            "MATCH t.k < 5",
            "ON TRUE",
            K::UnsupportedQueryShape,
            "< 5",
        ),
        (
            "LEFT",
            "MATCH q.k + IF(t.k IN (SELECT 1),0,1) <= 3",
            "ON TRUE",
            K::UnsupportedQueryShape,
            "<= 3",
        ),
        (
            "LEFT",
            "MATCH max(q.k) <= t.k",
            "ON TRUE",
            K::ExpressionNotScalar,
            "<= t.k",
        ),
        (
            "LEFT",
            "WHERE row_number() OVER () = 1 MATCH NULL",
            "ON TRUE",
            K::ExpressionNotScalar,
            "= 1",
        ),
        (
            "LEFT",
            "WHERE q.k IN (SELECT t.k) MATCH NULL",
            "ON TRUE",
            K::UnsupportedSubquery,
            "IN (SELECT",
        ),
        (
            "LEFT",
            "WHERE q.k IN (SELECT q.k) MATCH NULL",
            "ON TRUE",
            K::UnsupportedQueryShape,
            "q.k IN",
        ),
        (
            "LEFT",
            "WHERE q.k IN (SELECT v FROM (VALUES 1,2) y(v) WHERE v=q.k) MATCH NULL",
            "ON TRUE",
            K::UnsupportedQueryShape,
            "q.k IN",
        ),
        (
            "LEFT",
            "WHERE q.k = (SELECT q.k) MATCH NULL",
            "ON TRUE",
            K::UnsupportedQueryShape,
            "(SELECT q.k)",
        ),
        (
            "LEFT",
            "WHERE q.k IN (WITH u AS (SELECT t.k) SELECT 1) MATCH q.k <= t.k",
            "ON TRUE",
            K::UnsupportedSubquery,
            "IN (WITH",
        ),
        (
            "LEFT",
            "MATCH q.k <= (WITH u AS (SELECT q.k) SELECT k FROM u)",
            "ON TRUE",
            K::UnsupportedQueryShape,
            "(WITH u",
        ),
        (
            "LEFT",
            "MATCH q.k <= (SELECT t.k)",
            "ON TRUE",
            K::UnsupportedSubquery,
            "(SELECT t.k)",
        ),
        (
            "LEFT",
            "MATCH q.k+(SELECT q.k)<=t.k",
            "ON TRUE",
            K::UnsupportedQueryShape,
            "(SELECT q.k)",
        ),
    ] {
        let sql = format!("{left} {join} JOIN {right} {expression}) {tail}");
        let error = rejection(
            &sql,
            &[&Value, &Window, &Numeric, &Aggregate, &Collection, &System],
        );
        assert_eq!(error.kind(), kind, "{sql}: {error}");
        assert_eq!(
            error.span().unwrap().start(),
            sql.find(location).unwrap(),
            "{sql}: {error}"
        );
    }
}

#[test]
fn nearest_limits_the_left_scope_to_predicates_and_hides_the_original_alias() {
    use AnalyzeErrorKind as K;
    for (sql, kind) in [
        (
            "SELECT * FROM NEAREST (FROM (VALUES 1) q(k) MATCH q.k <= 2)",
            K::UnsupportedQueryShape,
        ),
        (
            "SELECT * FROM (VALUES 1) t(k) CROSS JOIN NEAREST (FROM (SELECT t.k) q(k) MATCH q.k <= 2)",
            K::UnknownColumn,
        ),
        (
            "SELECT * FROM (VALUES 1) t(k) CROSS JOIN NEAREST (FROM (VALUES 1) q(k) MATCH best.x < 2) best(x)",
            K::UnknownColumn,
        ),
        (
            "SELECT q.k FROM (VALUES 1) t(k) CROSS JOIN NEAREST (FROM (VALUES 1) q(k) MATCH q.k <= 2) best(x)",
            K::UnknownColumn,
        ),
        (
            "SELECT * FROM (VALUES 1) t(k) CROSS JOIN NEAREST (FROM (VALUES 1) q(k) MATCH q.k <= 2) best(x,y)",
            K::MismatchedColumnAliases,
        ),
        (
            "SELECT * FROM (VALUES 1) t(k) CROSS JOIN NEAREST (FROM (VALUES 1) q(k) MATCH q.k <= 2 AND q.k > 0)",
            K::UnsupportedQueryShape,
        ),
    ] {
        let error = rejection(sql, &[&Value, &Window, &Numeric]);
        assert_eq!(error.kind(), kind, "{sql}: {error}");
    }
    let sql = "SELECT t.k,q.v FROM (VALUES 5) t(k) LEFT JOIN NEAREST (FROM (VALUES (1,1),(9,2)) q(t,v) WHERE t.k=1 MATCH q.v<=2) ON TRUE";
    let error = rejection(sql, &[&Value, &Window]);
    assert_eq!(error.kind(), K::TypeMismatch, "{error}");
    assert_eq!(error.span().unwrap().start(), sql.rfind("t.k").unwrap());
}

#[test]
fn grouped_inputs_report_the_ungrouped_column_and_clause() {
    for (projection, tail, clause) in [
        ("b, count(*)", "", "b"),
        ("1, b", " ORDER BY count(*)", "b"),
        ("b + 1", " GROUP BY a", "b + 1"),
        ("*", " GROUP BY a", "*"),
        ("(ROW(a, b)).*", " GROUP BY a", "(ROW(a, b)).*"),
        ("a", " GROUP BY a HAVING b > 1", "b > 1"),
        ("count(*)", " HAVING max(a) > b", "max(a) > b"),
        ("1", " HAVING b > 0", "b > 0"),
        (
            "a",
            " GROUP BY GROUPING SETS ((a), ()) HAVING b > 1",
            "b > 1",
        ),
        ("DISTINCT b, min(a)", " HAVING min(a) >= 1", "b"),
    ] {
        let sql = format!("SELECT {projection} FROM (VALUES (1, 2)) t(a, b){tail}");
        let error = rejection(&sql, &[&Aggregate, &Numeric, &Value, &Collection]);
        assert_eq!(
            error.kind(),
            AnalyzeErrorKind::ExpressionNotAggregate,
            "{sql}: {error}"
        );
        assert!(
            error.message().to_ascii_lowercase().contains("'b'"),
            "{sql}: {error}"
        );
        let span = error.span().unwrap();
        assert_eq!(&sql[span.start()..span.end()], clause, "{sql}");
    }
}

#[test]
fn distinct_lexical_bindings_do_not_match_group_keys() {
    for (selected, key) in [
        ("abs(a) BETWEEN 1 AND 3", "abs(a) BETWEEN 1 AND 4"),
        (
            "transform(ARRAY[a], x -> x + 1)",
            "transform(ARRAY[a], y -> y + 1)",
        ),
        (
            "transform(ARRAY[a], x -> transform(ARRAY[1], y -> x))",
            "transform(ARRAY[a], x -> transform(ARRAY[1], y -> y))",
        ),
    ] {
        let sql = format!("SELECT {selected} FROM (VALUES 1, 2) t(a) GROUP BY {key}");
        let error = rejection(&sql, &[&Aggregate, &Collection, &Numeric, &Value]);
        assert_eq!(
            error.kind(),
            AnalyzeErrorKind::ExpressionNotAggregate,
            "{sql}: {error}"
        );
    }
}

#[test]
fn grouping_recognizes_aggregates_inside_datetime_expressions() {
    use crate::fixtures::{analyze_table_free, session};
    use novarocks_scalar_types::{
        StatementStartUtc, StatementTimeEnvironment, TemporalLocale, TimeZoneKey,
    };
    use novarocks_sql::compiler::SqlCompileIntent;
    use novarocks_sql::sql_mode::SqlSemanticSettings;

    let semantics = SqlSemanticSettings::default().with_statement_time(StatementTimeEnvironment {
        start: StatementStartUtc::try_new(1_704_067_200, 0).unwrap(),
        zone: TimeZoneKey::parse("UTC").unwrap(),
        locale: TemporalLocale::English,
    });
    let functions = installed![Aggregate, Conversion, Temporal, Value, Text];
    for expr in ["max(ts) AT TIME ZONE 'UTC'", "max(ts) AT LOCAL"] {
        let sql =
            format!("SELECT a, {expr} FROM (VALUES (1, TIMESTAMP '2020-01-01 00:00:00')) t(a, ts)");
        let error = match analyze_table_free(
            &sql,
            SqlCompileIntent::AnalyzeOnly,
            session(semantics.clone(), true),
            functions.clone(),
            &SqlCompileControl::unbounded(),
        ) {
            Err(SqlCompileError::Analyze(error)) => error,
            Err(error) => panic!("{sql}: {error:?}"),
            Ok(_) => panic!("expected grouping rejection for {sql}"),
        };
        assert_eq!(
            error.kind(),
            AnalyzeErrorKind::ExpressionNotAggregate,
            "{sql}: {error}"
        );
    }
}
