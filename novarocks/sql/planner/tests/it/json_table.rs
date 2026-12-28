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
use novarocks_expression_types::ExprKind;
use novarocks_functions::testkit::bundle_metadata;
use novarocks_physical_plan::NodeKind;
use novarocks_scalar_types::FunctionValueType;
use novarocks_sql::analyze_error::{AnalyzeError, AnalyzeErrorKind};
use novarocks_sql::compiler::{SqlAnalyzeOutput, SqlCompileControl, SqlCompileError};
use novarocks_sql::testkit::EmptyCatalog;
use novarocks_sql_parser::parser::parse_query;
use novarocks_sql_testkit::sql_source_in;

use crate::fixtures::authors::{Aggregate, Collection, Conversion, Json, Numeric, Text, Value};
use crate::fixtures::{analyze_query, compile_table_free, expression_sources, session};

fn analyze(sql: &str) -> Result<SqlAnalyzeOutput, SqlCompileError> {
    use novarocks_sql::compiler::SqlPlannerTableSnapshot;
    let query = parse_query(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    analyze_query(
        query,
        &SqlPlannerTableSnapshot::new(&EmptyCatalog),
        &bundle_metadata(&[
            &Aggregate,
            &Collection,
            &Conversion,
            &Json,
            &Numeric,
            &Text,
            &Value,
        ]),
        SqlCompileControl::unbounded(),
    )
}

#[track_caller]
fn rejection(sql: &str) -> AnalyzeError {
    match analyze(sql) {
        Err(SqlCompileError::Analyze(error)) => error,
        Err(error) => panic!("{sql}: expected an analysis error, got {error:?}"),
        Ok(_) => panic!("{sql}: expected a rejection"),
    }
}

/// The rejected text is the last occurrence of `at` in `sql`.
#[track_caller]
fn assert_rejection(sql: &str, kind: AnalyzeErrorKind, at: &str, message: &str) {
    let error = rejection(sql);
    assert_eq!(error.kind(), kind, "{sql}: {error}");
    assert!(error.message().contains(message), "{sql}: {error}");
    let span = error.span().unwrap_or_else(|| panic!("{sql}: no position"));
    assert_eq!(span.start(), sql.rfind(at).unwrap(), "{sql}: {error}");
}

/// The result columns of a completed plan.
#[track_caller]
fn columns(sql: &str) -> Vec<(String, FunctionValueType)> {
    let source = compile_table_free(
        installed![Collection, Conversion, Json, Numeric, Text, Value],
        sql,
        session(Default::default(), true),
        &SqlCompileControl::unbounded(),
    )
    .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    let port = source.plan().result_port().expect("result port");
    port.fields
        .iter()
        .map(|field| (field.name.to_string(), field.ty.clone()))
        .collect()
}

#[track_caller]
fn assert_columns(sql: &str, expected: &[(&str, DataType)]) {
    let expected: Vec<_> = expected
        .iter()
        .map(|(name, ty)| (name.to_string(), FunctionValueType::new(ty.clone(), true)))
        .collect();
    assert_eq!(columns(sql), expected, "{sql}");
}

#[test]
fn columns_take_canonical_names_declared_types_and_aliases() {
    assert_columns(
        "SELECT * FROM JSON_TABLE('[1]', 'lax $[*]' AS root COLUMNS (\
         n FOR ORDINALITY, a INTEGER PATH 'lax $', \"b c\" VARCHAR, \
         q VARCHAR FORMAT JSON PATH 'lax $'))",
        &[
            ("N", DataType::Int64),
            ("A", DataType::Int32),
            ("b c", DataType::Utf8View),
            ("Q", DataType::Utf8View),
        ],
    );
    assert_columns(
        "SELECT y, x FROM JSON_TABLE('[1]', 'lax $' COLUMNS (\
         a INTEGER, b BIGINT)) AS jt(x, y)",
        &[("y", DataType::Int64), ("x", DataType::Int32)],
    );
    // Nested columns stay where they are declared among their parent's.
    assert_columns(
        "SELECT * FROM JSON_TABLE('[1]', 'lax $' COLUMNS (\
         NESTED 'lax $' AS p COLUMNS (a INTEGER, NESTED 'lax $' COLUMNS (b FOR ORDINALITY), \
         c VARCHAR), d DOUBLE, NESTED 'lax $' COLUMNS (e INTEGER)))",
        &[
            ("A", DataType::Int32),
            ("B", DataType::Int64),
            ("C", DataType::Utf8View),
            ("D", DataType::Float64),
            ("E", DataType::Int32),
        ],
    );
    let unnest = columns("SELECT u.x FROM UNNEST(ARRAY[1]) AS u(x)");
    let table = columns("SELECT u.x FROM JSON_TABLE('1', 'lax $' COLUMNS (a INTEGER)) AS u(x)");
    assert_eq!(unnest[0].0, table[0].0);
    for columns in [
        "a INTEGER, A BIGINT",
        "root INTEGER",
        "a INTEGER, NESTED 'lax $' COLUMNS (a INTEGER)",
        "a INTEGER, NESTED 'lax $' AS a COLUMNS (b INTEGER)",
        "NESTED 'lax $' COLUMNS (NESTED 'lax $' AS root COLUMNS (b INTEGER))",
    ] {
        assert_eq!(
            rejection(&format!(
                "SELECT 1 FROM JSON_TABLE('[1]', 'lax $' AS root COLUMNS ({columns}))"
            ))
            .kind(),
            AnalyzeErrorKind::DuplicateColumnOrPathName,
            "{columns}"
        );
    }
    // Only the canonical spellings are compared.
    columns("SELECT 1 FROM JSON_TABLE('[1]', 'lax $' AS \"a\" COLUMNS (a INTEGER, \"A \" BIGINT))");
}

#[test]
fn declarations_are_refused_at_their_own_position() {
    use AnalyzeErrorKind as K;
    for (sql, kind, at, message) in [
        (
            "SELECT * FROM JSON_TABLE('[1]', 'lax $' COLUMNS (a INTEGER PATH 'lax $v'))",
            K::InvalidJsonPath,
            "'lax $v'",
            "no value passed for parameter v",
        ),
        (
            "SELECT * FROM JSON_TABLE('[1]', 'lax $' COLUMNS (a INTEGER, b ARRAY(INTEGER)))",
            K::TypeMismatch,
            "b ARRAY",
            "Invalid return type",
        ),
        (
            "SELECT * FROM JSON_TABLE('[1]', 'lax $' COLUMNS (b INTEGER FORMAT JSON))",
            K::TypeMismatch,
            "b INTEGER",
            "Cannot output JSON value",
        ),
        (
            "SELECT * FROM JSON_TABLE(123, 'lax $' COLUMNS (a INTEGER))",
            K::TypeMismatch,
            "123",
            "Cannot read input",
        ),
        (
            "SELECT * FROM JSON_TABLE('[1]', 'lax $' COLUMNS (\
             a INTEGER DEFAULT (SELECT 1) ON EMPTY))",
            K::UnsupportedSubquery,
            "(SELECT",
            "Subqueries are not supported in JSON_TABLE default expressions",
        ),
        (
            "SELECT * FROM JSON_TABLE(max('[1]'), 'lax $' COLUMNS (a INTEGER))",
            K::ExpressionNotScalar,
            "max",
            "JSON_TABLE input expression cannot contain aggregations",
        ),
        (
            "SELECT * FROM JSON_TABLE('[1]', 'lax $' PASSING max(1) AS v COLUMNS (a INTEGER))",
            K::ExpressionNotScalar,
            "max",
            "JSON_TABLE path parameter cannot contain aggregations",
        ),
        (
            "SELECT * FROM JSON_TABLE('[1]', 'lax $' COLUMNS (a INTEGER DEFAULT max(1) ON EMPTY))",
            K::ExpressionNotScalar,
            "max",
            "default expression for JSON_TABLE column cannot contain aggregations",
        ),
        (
            "SELECT * FROM JSON_TABLE('[1]', 'lax $' PASSING 1 AS \"v\" COLUMNS (\
             NESTED PATH 'lax $v' COLUMNS (a INTEGER)))",
            K::InvalidJsonPath,
            "'lax $v'",
            "no value passed for parameter v",
        ),
        (
            "SELECT * FROM JSON_TABLE('[1]', 'lax $' COLUMNS (NESTED 'lax $' COLUMNS (\
             NESTED 'lax $' COLUMNS (a INTEGER DEFAULT max(1) ON EMPTY))))",
            K::ExpressionNotScalar,
            "max",
            "default expression for JSON_TABLE column cannot contain aggregations",
        ),
        (
            "SELECT * FROM JSON_TABLE(missing, 'lax $' COLUMNS (a INTEGER))",
            K::UnknownColumn,
            "missing",
            "missing",
        ),
    ] {
        assert_rejection(sql, kind, at, message);
    }
    let error =
        rejection("SELECT * FROM JSON_TABLE('[1]', 'lax $' COLUMNS (a INTEGER)) AS t(b, c)");
    assert_eq!(error.kind(), K::MismatchedColumnAliases);
    assert_eq!(
        error.message(),
        "Column alias list has 2 entries but 't' has 1 columns available"
    );
}

#[test]
fn plans_name_every_path_once_at_its_own_level() {
    use AnalyzeErrorKind as K;
    let query = |root: &str, nested: &str, plan: &str| {
        format!("SELECT * FROM JSON_TABLE('[1]', 'lax $'{root} COLUMNS ({nested}) PLAN {plan})")
    };
    let siblings = "NESTED 'lax $' AS p COLUMNS (a INTEGER, \
        NESTED 'lax $' AS q COLUMNS (b INTEGER)), NESTED 'lax $' AS s COLUMNS (c INTEGER)";
    let ints = |names: [&'static str; 3]| names.map(|name| (name, DataType::Int32));
    for (root, plan) in [
        ("", "DEFAULT (INNER)"),
        ("", "DEFAULT (CROSS, INNER)"),
        (" AS r", "(r OUTER ((p INNER q) UNION s))"),
        (" AS r", "(r INNER (s CROSS (p OUTER q)))"),
        (" AS \"R\"", "(\"R\" OUTER (\"S\" UNION (p INNER q)))"),
    ] {
        // The plan never moves a declared column.
        assert_columns(&query(root, siblings, plan), &ints(["A", "B", "C"]));
    }
    assert_columns(
        &query(" AS r", "a INTEGER", "(r)"),
        &[("A", DataType::Int32)],
    );

    let named = "NESTED 'lax $' AS p COLUMNS (a INTEGER)";
    let unnamed = "NESTED 'lax $[0]' COLUMNS (a INTEGER)";
    let duplicate = "NESTED 'lax $' AS p COLUMNS (a INTEGER, a INTEGER)";
    for (root, nested, plan, kind, at, message) in [
        (
            "",
            "a INTEGER",
            "(r)",
            K::MissingPathName,
            "'[1]'",
            "All JSON paths must be named",
        ),
        (
            " AS r",
            unnamed,
            "(r OUTER p)",
            K::MissingPathName,
            "'lax $[0]'",
            "All JSON paths",
        ),
        (
            "",
            unnamed,
            "DEFAULT (INNER)",
            K::MissingPathName,
            "'lax $[0]'",
            "All nested JSON",
        ),
        (
            " AS r",
            "a INTEGER",
            "(s)",
            K::InvalidPlan,
            "s)",
            "Paths not included: R",
        ),
        (
            " AS r",
            named,
            "(r)",
            K::InvalidPlan,
            "r)",
            "Paths not included: P",
        ),
        (
            " AS r",
            named,
            "(r CROSS p)",
            K::InvalidPlan,
            "r CROSS",
            "must either be a single",
        ),
        (
            " AS r",
            named,
            "(r OUTER (p UNION p))",
            K::InvalidPlan,
            "p))",
            "Duplicate reference to JSON path name in sibling plan: P",
        ),
        (
            " AS r",
            siblings,
            "(r OUTER (p UNION q UNION s))",
            K::InvalidPlan,
            "r OUTER",
            "unavailable JSON path names: Q",
        ),
        // Column and name errors come before plan errors.
        (
            " AS r",
            duplicate,
            "(s)",
            K::DuplicateColumnOrPathName,
            "a INTEGER)",
            "must be unique",
        ),
    ] {
        assert_rejection(&query(root, nested, plan), kind, at, message);
    }
}

#[test]
fn joins_accept_only_on_true_and_restrict_left_references() {
    use AnalyzeErrorKind as K;
    let table = "JSON_TABLE('[1]', 'lax $' COLUMNS (a INTEGER))";
    for sql in [
        format!("SELECT * FROM (VALUES 1) t(x), {table}"),
        format!("SELECT * FROM (VALUES 1) t(x) CROSS JOIN {table}"),
        format!("SELECT * FROM (VALUES 1) t(x) RIGHT JOIN {table} ON TRUE"),
        format!("SELECT * FROM (VALUES 1) t(x) FULL JOIN {table} AS j ON TRUE"),
        "SELECT * FROM (VALUES '[1]') t(x) LEFT JOIN JSON_TABLE((SELECT x), 'lax $' \
         PASSING (SELECT 0) AS \"i\" COLUMNS (a VARCHAR DEFAULT x ON EMPTY)) ON TRUE"
            .to_string(),
    ] {
        assert_eq!(columns(&sql).len(), 2, "{sql}");
    }
    for (kind, name) in [
        ("JOIN", "INNER"),
        ("LEFT JOIN", "LEFT"),
        ("RIGHT JOIN", "RIGHT"),
        ("FULL JOIN", "FULL"),
    ] {
        assert_rejection(
            &format!("SELECT * FROM (VALUES 1) t(x) {kind} {table} ON x = a"),
            K::UnsupportedQueryShape,
            "x = a",
            &format!("{name} JOIN involving JSON_TABLE is only supported with condition ON TRUE"),
        );
    }
    assert_eq!(
        rejection(&format!(
            "SELECT * FROM (VALUES 1) t(x) JOIN {table} USING (x)"
        ))
        .kind(),
        K::UnsupportedQueryShape
    );
    for name in ["RIGHT", "FULL"] {
        for table in [
            "JSON_TABLE(leftside, 'lax $' COLUMNS (a INTEGER))",
            "JSON_TABLE((SELECT leftside), 'lax $' COLUMNS (a INTEGER))",
            "JSON_TABLE('[1]', 'lax $' PASSING leftside AS v COLUMNS (a INTEGER))",
            "JSON_TABLE('[1]', 'lax $' COLUMNS (a VARCHAR DEFAULT leftside ON EMPTY))",
        ] {
            assert_rejection(
                &format!("SELECT * FROM (VALUES '[1]') t(leftside) {name} JOIN {table} ON TRUE"),
                K::InvalidColumnReference,
                "leftside",
                &format!("LATERAL reference not allowed in {name} JOIN"),
            );
        }
    }
}

#[test]
fn one_call_selects_all_rows_and_each_level_expands_once() {
    let single = "SELECT t.k, j.n, j.a, j.b FROM fixture t LEFT JOIN JSON_TABLE(t.k, 'lax $[*]' COLUMNS (\
         n FOR ORDINALITY, a INTEGER PATH 'lax $.a' DEFAULT -1 ON EMPTY, \
         b VARCHAR FORMAT JSON PATH 'lax $.b')) j ON TRUE";
    let nested = "SELECT t.k, j.a, j.b, j.c, j.d FROM fixture t, JSON_TABLE(t.k, 'lax $[*]' COLUMNS (\
         a INTEGER PATH 'lax $.a', \
         NESTED 'lax $.b[*]' COLUMNS (b INTEGER PATH 'lax $', \
             NESTED 'lax $.c[*]' COLUMNS (c INTEGER PATH 'lax $')), \
         NESTED 'lax $.d[*]' COLUMNS (d INTEGER PATH 'lax $'))) j";
    // UNION shares one array, while every CROSS factor expands its own.
    let crossed = "SELECT t.k, j.a, j.b, j.c FROM fixture t, JSON_TABLE(t.k, 'lax $[*]' AS r COLUMNS (\
         NESTED 'lax $.a[*]' AS a_path COLUMNS (a INTEGER PATH 'lax $'), \
         NESTED 'lax $.b[*]' AS b_path COLUMNS (b INTEGER PATH 'lax $'), \
         NESTED 'lax $.c[*]' AS c_path COLUMNS (c INTEGER PATH 'lax $')) \
         PLAN (r INNER (c_path CROSS (a_path UNION b_path)))) j";
    for (sql, levels, columns) in [
        (single, 1, [1, 1]),
        (nested, 3, [4, 0]),
        (crossed, 3, [3, 0]),
    ] {
        let source = sql_source_in(
            installed![Value, Json, Collection, Conversion, Numeric],
            sql,
            DataType::Utf8,
        );
        let expansions = source
            .plan()
            .fragments()
            .values()
            .flat_map(|fragment| fragment.nodes().values())
            .filter(|node| matches!(node.kind, NodeKind::TableFunction { .. }))
            .count();
        assert_eq!(expansions, levels, "{sql}");
        let calls = |expected: &str| {
            expression_sources(&source)
                .filter(|(_, _, node)| {
                    matches!(&node.kind, ExprKind::FunctionCall { function, .. }
                        if function.function_id.as_str() == expected)
                })
                .count()
        };
        assert_eq!(calls("builtin.scalar/__json_path_items/v1"), 1, "{sql}");
        assert_eq!(
            calls("builtin.scalar/__json_path_value/v1"),
            columns[0],
            "{sql}"
        );
        assert_eq!(
            calls("builtin.scalar/__json_path_query/v1"),
            columns[1],
            "{sql}"
        );
    }
}
