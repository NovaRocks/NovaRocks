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

//! PIVOT is one aggregation with a filtered call for each value.

use arrow::datatypes::{DataType, Field};
use novarocks_functions::testkit::bundle_metadata;
use novarocks_physical_plan::{NodeKind, PhysicalPlan};
use novarocks_sql::analyze_error::{AnalyzeError, AnalyzeErrorKind};
use novarocks_sql::compiler::{SqlCompileControl, SqlCompileError, SqlPlannerTableSnapshot};
use novarocks_sql::testkit::EmptyCatalog;
use novarocks_sql_parser::parser::parse_query;
use novarocks_sql_testkit::sql_source_with_declared_fields_in;

use crate::fixtures::analyze_query;
use crate::fixtures::authors::{Aggregate, Conversion, Numeric, Value};

#[derive(Debug, PartialEq)]
struct Shape {
    scans: usize,
    /// Keys, calls and filtered calls of the stage that reads the input.
    input_stage: (usize, usize, usize),
    names: Vec<String>,
}

#[track_caller]
fn shape(sql: &str) -> Shape {
    let compiled = sql_source_with_declared_fields_in(
        installed![Aggregate, Numeric, Value, Conversion, Text],
        sql,
        &[
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
        ],
    );
    let plan: &PhysicalPlan = compiled.plan();
    let nodes = || {
        plan.fragments()
            .values()
            .flat_map(|fragment| fragment.nodes().values())
    };
    let stages = nodes()
        .filter_map(|node| match &node.kind {
            NodeKind::Aggregate {
                group_by, calls, ..
            } => Some((
                group_by.len(),
                calls.len(),
                calls
                    .iter()
                    .filter(|call| call.filter_root.is_some())
                    .count(),
            )),
            _ => None,
        })
        .collect::<Vec<_>>();
    Shape {
        scans: nodes()
            .filter(|node| matches!(node.kind, NodeKind::Scan { .. }))
            .count(),
        // Only the stage that reads rows can filter them.
        input_stage: stages.into_iter().max_by_key(|stage| stage.2).unwrap(),
        names: plan
            .result_port()
            .unwrap()
            .fields
            .iter()
            .map(|field| field.name.to_string())
            .collect(),
    }
}

#[test]
fn every_value_filters_its_own_call_over_one_scan() {
    for (sql, input_stage, names) in [
        (
            "SELECT * FROM t PIVOT (sum(a) FOR b IN (1, 2 AS two) GROUP BY a)",
            (1, 2, 2),
            vec!["A", "1", "TWO"],
        ),
        // Equal values keep their columns and share one call. A count needs no
        // argument.
        (
            "SELECT * FROM t PIVOT (count(*) AS n FOR b IN (1, 1, NULL))",
            (0, 2, 2),
            vec!["1_N", "1_N", "null_N"],
        ),
        // The values come before the aggregations, and every call of a slot
        // is filtered. Repeat adds one key that tells its sets apart.
        (
            "SELECT * FROM t PIVOT (sum(a) - max(a) AS d, count(*) FILTER (WHERE a > 0) AS n
             FOR (a, b) IN ((1, 2), (1, NULL) AS u) GROUP BY ROLLUP(a))",
            (2, 6, 6),
            vec!["A", "1_2_D", "1_2_N", "U_D", "U_N"],
        ),
        // A key is one output column for each place that writes it.
        (
            "SELECT * FROM t PIVOT (sum(a) FOR b IN (1)
             GROUP BY a + 1, b, GROUPING SETS ((a, b), (a), ()))",
            (4, 1, 1),
            vec!["a + 1", "B", "A", "B", "A", "1"],
        ),
    ] {
        assert_eq!(
            shape(sql),
            Shape {
                scans: 1,
                input_stage,
                names: names.into_iter().map(str::to_owned).collect(),
            },
            "{sql}"
        );
    }
}

/// A subquery inside a call is planned with the input, not with the copies.
#[test]
fn a_subquery_inside_a_call_is_planned_once() {
    for call in [
        "sum(a) FILTER (WHERE EXISTS (SELECT 1 FROM t WHERE a > 5))",
        "sum(a) FILTER (WHERE a IN (SELECT b FROM t))",
        "sum(a + (SELECT max(b) FROM t))",
    ] {
        // IN also reads its subquery to count the rows and the NULL values.
        let [one, three] = ["1", "1, 2, 3"].map(|values| {
            shape(&format!(
                "SELECT * FROM t PIVOT ({call} FOR b IN ({values}))"
            ))
            .scans
        });
        assert!(one >= 2, "{call}");
        assert_eq!(one, three, "{call}");
    }
}

/// The limit counts the written sets, whatever PIVOT adds to them.
#[test]
fn a_pivot_has_the_grouping_set_limit_of_a_select() {
    let query = |keys: usize| {
        let keys = vec!["a"; keys].join(", ");
        format!(
            "SELECT * FROM t PIVOT (sum(a) AS s, count(*) AS n FOR b IN (1, 2)
             GROUP BY DISTINCT CUBE ({keys}))"
        )
    };
    assert_eq!(shape(&query(11)).names.len(), 11 + 4);
    let sql = query(12).replace("FROM t ", "FROM (VALUES (1, 2)) t(a, b) ");
    assert_eq!(
        rejection(&sql).kind(),
        AnalyzeErrorKind::TooManyGroupingSets
    );
}

/// The formatted value names its column.
#[test]
fn a_value_without_an_alias_is_named_after_its_text() {
    for (value, name) in [
        ("-2", "-2"),
        ("1.5", "DECIMAL '1.5'"),
        ("2e1", "2E1"),
        ("1 + 1", "(1 + 1)"),
        ("- (1 + 1)", "-(1 + 1)"),
        ("cast(2 as Integer)", "CAST(2 AS Integer)"),
        ("abs(-1)", "abs(-1)"),
        (
            "if(1 = 2 and not true, 1)",
            "IF(((1 = 2) AND (NOT true)), 1)",
        ),
        (
            "case when 1 in (1, 2) then 1 else 2 end",
            "(CASE WHEN (1 IN (1, 2)) THEN 1 ELSE 2 END)",
        ),
        ("case 1 when 2 then 1 end", "(CASE 1 WHEN 2 THEN 1 END)"),
        ("coalesce(null, 1)", "COALESCE(null, 1)"),
        (
            "if(1 between 0 and 2 or 1 is null, 1)",
            "IF(((1 BETWEEN 0 AND 2) OR (1 IS NULL)), 1)",
        ),
    ] {
        let sql = format!("SELECT * FROM t PIVOT (sum(a) FOR b IN ({value}))");
        assert_eq!(shape(&sql).names, [name], "{value}");
    }
}

#[track_caller]
fn rejection(sql: &str) -> AnalyzeError {
    match analyze_query(
        parse_query(sql).unwrap(),
        &SqlPlannerTableSnapshot::new(&EmptyCatalog),
        &bundle_metadata(&[&Aggregate, &Numeric, &Value, &Conversion]),
        SqlCompileControl::unbounded(),
    ) {
        Err(SqlCompileError::Analyze(error)) => error,
        Err(error) => panic!("{sql}: {error}"),
        Ok(_) => panic!("{sql}: analysis succeeded"),
    }
}

#[test]
fn the_first_mistake_is_reported_at_its_own_text() {
    use AnalyzeErrorKind as Kind;
    for (pivot, kind, text) in [
        // The shape comes before every name.
        (
            "nope(x) FOR nope IN ((1, 2))",
            Kind::InvalidArgument,
            "(1, 2)",
        ),
        (
            "nope(x) AS s, count(*) FOR nope IN (1)",
            Kind::MissingColumnAliases,
            "count(*)",
        ),
        // Then the column, the values, the keys and the call.
        (
            "nope(x) FOR nope IN (k) GROUP BY 1",
            Kind::UnknownColumn,
            "nope",
        ),
        (
            "nope(x) FOR k IN (1, k) GROUP BY 1",
            Kind::ExpressionNotConstant,
            "k",
        ),
        (
            "nope(x) FOR k IN (1, 'a') GROUP BY 1",
            Kind::TypeMismatch,
            "'a'",
        ),
        (
            "nope(x) FOR k IN (1) GROUP BY 1",
            Kind::InvalidColumnReference,
            "1",
        ),
        ("k FOR k IN (1)", Kind::ExpressionNotAggregate, "k"),
        (
            "sum(k) FOR k IN (random())",
            Kind::ExpressionNotConstant,
            "random()",
        ),
        (
            "sum(k) FOR k IN ((SELECT 1))",
            Kind::ExpressionNotConstant,
            "(SELECT 1)",
        ),
        (
            "sum(k) FOR k IN (1) GROUP BY AUTO",
            Kind::UnsupportedExpression,
            "AUTO",
        ),
        ("sum(nope) FOR k IN (1)", Kind::UnknownColumn, "nope"),
        // The values of a tuple are read in order, before any key.
        (
            "sum(nope) FOR (k, m) IN ((1, 2), (1, m)) GROUP BY 1",
            Kind::ExpressionNotConstant,
            "m",
        ),
        (
            "sum(nope) FOR (k, m) IN ((1, 2), (1, 3)) GROUP BY 1",
            Kind::InvalidColumnReference,
            "1",
        ),
        (
            "sum(k) FOR k IN (1) GROUP BY ROLLUP(k), AUTO",
            Kind::UnsupportedExpression,
            "AUTO",
        ),
        (
            "sum(k) + (SELECT 1) FOR k IN (1)",
            Kind::UnsupportedExpression,
            "(SELECT 1)",
        ),
        (
            "sum(k) + grouping(k) FOR k IN (1) GROUP BY ROLLUP(k)",
            Kind::UnsupportedExpression,
            "grouping(k)",
        ),
    ] {
        let sql = format!("SELECT * FROM (VALUES (1, 2)) t(k, m) PIVOT ({pivot})");
        let error = rejection(&sql);
        assert_eq!(error.kind(), kind, "{pivot}: {error}");
        let span = error.span().unwrap();
        assert_eq!(&sql[span.start()..span.end()], text, "{pivot}: {error}");
        // The GROUP BY ordinal also spells the first value.
        if kind == Kind::InvalidColumnReference {
            assert!(span.start() > sql.find("GROUP BY").unwrap());
        }
    }
}
