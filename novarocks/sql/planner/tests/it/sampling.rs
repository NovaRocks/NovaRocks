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
use novarocks_expression_types::ExprKind;
use novarocks_functions::testkit::bundle_metadata;
use novarocks_physical_plan::{NodeKind, PhysicalNode, PhysicalPlan};
use novarocks_sql::analyze_error::{AnalyzeError, AnalyzeErrorKind};
use novarocks_sql::compiler::{SqlCompileControl, SqlCompileError, SqlPlannerTableSnapshot};
use novarocks_sql::testkit::EmptyCatalog;
use novarocks_sql_parser::parser::parse_query;
use novarocks_sql_testkit::sql_source_with_declared_fields_in;

use crate::fixtures::analyze_query;
use crate::fixtures::authors::{Aggregate, Numeric, Value};

#[track_caller]
fn with_plan<R>(sql: &str, read: impl FnOnce(&PhysicalPlan) -> R) -> R {
    let compiled = sql_source_with_declared_fields_in(
        installed![Aggregate, Numeric, Value],
        sql,
        &[
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
        ],
    );
    read(compiled.plan())
}

fn draws(node: &PhysicalNode) -> usize {
    node.expressions
        .iter()
        .flat_map(|unit| unit.definitions())
        .filter(|definition| {
            matches!(&definition.kind, ExprKind::FunctionCall { function, .. }
                if function.function_id.as_str().starts_with("builtin.scalar/random"))
        })
        .count()
}

/// What each random choice reads, by the kind of its input node.
fn sampled_inputs(plan: &PhysicalPlan) -> Vec<&'static str> {
    let mut inputs = Vec::new();
    for fragment in plan.fragments().values() {
        for node in fragment.nodes().values() {
            let draws = draws(node);
            if draws == 0 {
                continue;
            }
            assert!(matches!(node.kind, NodeKind::Filter { .. }), "{node:?}");
            let mut input = &fragment.nodes()[&node.inputs[0]];
            // Projections and exchanges keep every row.
            while let NodeKind::Project { .. } = input.kind {
                input = &fragment.nodes()[&input.inputs[0]];
            }
            let kind = match input.kind {
                NodeKind::Scan { .. } => "scan",
                NodeKind::HashJoin { .. } => "join",
                NodeKind::Aggregate { .. } => "aggregate",
                NodeKind::Limit { .. } => "limit",
                NodeKind::Filter { .. } => "filter",
                _ => "exchange",
            };
            inputs.extend(std::iter::repeat_n(kind, draws));
        }
    }
    inputs.sort_unstable();
    inputs
}

#[test]
fn a_sample_filters_the_rows_of_its_own_relation() {
    for (sql, expected) in [
        (
            "SELECT count(*) FROM t TABLESAMPLE BERNOULLI (50)",
            vec!["scan"],
        ),
        (
            "SELECT s.b, r.b FROM t s TABLESAMPLE BERNOULLI (50) JOIN t r ON s.a = r.a",
            vec!["scan"],
        ),
        (
            "SELECT count(*) FROM (t s JOIN t r ON s.a = r.a) TABLESAMPLE BERNOULLI (50)",
            vec!["join"],
        ),
        (
            "SELECT * FROM (SELECT a, count(*) FROM t GROUP BY a) s TABLESAMPLE BERNOULLI (50)",
            vec!["aggregate"],
        ),
        // Every row that the statement does not sample is still there.
        ("SELECT count(*) FROM t TABLESAMPLE BERNOULLI (100)", vec![]),
    ] {
        with_plan(sql, |plan| {
            assert_eq!(sampled_inputs(plan), expected, "{sql}");
        });
    }
    // Two choices about one relation are independent of each other.
    with_plan(
        "SELECT a FROM (t TABLESAMPLE BERNOULLI (50)) TABLESAMPLE BERNOULLI (50)",
        |plan| assert_eq!(sampled_inputs(plan).len(), 2),
    );
}

#[test]
fn references_to_a_cte_share_its_sample_and_draw_their_own() {
    for (sql, expected) in [
        (
            "WITH s AS (SELECT a FROM t TABLESAMPLE BERNOULLI (50))
             SELECT count(*) FROM s x JOIN s y ON x.a = y.a",
            1,
        ),
        (
            "WITH s AS (SELECT a FROM t)
             SELECT count(*) FROM s x TABLESAMPLE BERNOULLI (50)
             JOIN s y TABLESAMPLE BERNOULLI (50) ON x.a = y.a",
            2,
        ),
    ] {
        with_plan(sql, |plan| {
            assert_eq!(sampled_inputs(plan).len(), expected, "{sql}");
        });
    }
}

#[test]
fn a_system_sample_needs_the_rows_of_one_base_table() {
    let compile = |sql: &str| {
        std::panic::catch_unwind(|| with_plan(sql, |plan| sampled_inputs(plan).len())).ok()
    };
    for relation in [
        "(t a CROSS JOIN t b)",
        "(SELECT DISTINCT a FROM t)",
        "(SELECT a FROM t LIMIT 5)",
        "(SELECT count(*) FROM t)",
        "(SELECT a FROM t UNION ALL SELECT a FROM t)",
        // A sample inside the definition works for any number of references.
        "s",
    ] {
        let sql = |percentage| {
            format!(
                "WITH s AS (SELECT a FROM t)
                 SELECT * FROM {relation} TABLESAMPLE SYSTEM ({percentage})"
            )
        };
        assert_eq!(compile(&sql(50)), None, "{relation}");
        for percentage in [0, 100] {
            assert_eq!(compile(&sql(percentage)), Some(0), "{relation}");
        }
    }
}

#[track_caller]
fn rejection(sql: &str) -> AnalyzeError {
    match analyze_query(
        parse_query(sql).unwrap(),
        &SqlPlannerTableSnapshot::new(&EmptyCatalog),
        &bundle_metadata(&[&Aggregate, &Numeric, &Value]),
        SqlCompileControl::unbounded(),
    ) {
        Err(SqlCompileError::Analyze(error)) => error,
        Err(error) => panic!("{sql}: {error}"),
        Ok(_) => panic!("{sql}: expected a rejection"),
    }
}

#[test]
fn a_percentage_is_a_number_from_0_to_100_that_reads_no_input() {
    use AnalyzeErrorKind::{
        ExpressionNotConstant, InvalidArgument, InvalidTableFunctionInvocation, NumericOutOfRange,
        TypeMismatch, UnsupportedExpression,
    };
    for (relation, kind, at) in [
        ("t(x) TABLESAMPLE BERNOULLI (x)", ExpressionNotConstant, "x"),
        (
            "t(x) TABLESAMPLE BERNOULLI (nope)",
            ExpressionNotConstant,
            "nope",
        ),
        (
            "t(x) TABLESAMPLE BERNOULLI ((SELECT 1))",
            ExpressionNotConstant,
            "(SELECT 1)",
        ),
        ("t(x) TABLESAMPLE BERNOULLI (NULL)", InvalidArgument, "NULL"),
        ("t(x) TABLESAMPLE BERNOULLI (-1)", NumericOutOfRange, "-1"),
        ("t(x) TABLESAMPLE BERNOULLI (101)", NumericOutOfRange, "101"),
        ("t(x) TABLESAMPLE BERNOULLI ('50')", TypeMismatch, "'50'"),
        ("t(x) TABLESAMPLE BERNOULLI (true)", TypeMismatch, "true"),
        (
            "t(x) TABLESAMPLE SYSTEM (50)",
            UnsupportedExpression,
            "(VALUES 7) AS t(x) TABLESAMPLE SYSTEM (50)",
        ),
        ("t(x) TABLESAMPLE SYSTEM (101)", NumericOutOfRange, "101"),
    ] {
        let sql = format!("SELECT * FROM (VALUES 7) AS {relation}");
        let error = rejection(&sql);
        assert_eq!(error.kind(), kind, "{sql}: {error}");
        let span = error.span().unwrap();
        assert_eq!(&sql[span.start()..span.end()], at, "{sql}: {error}");
    }
    for alias in ["", " AS e"] {
        let sql = format!(
            "SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1 a, 2 b), DESCRIPTOR(b))){alias}
             TABLESAMPLE BERNOULLI (50)"
        );
        assert_eq!(
            rejection(&sql).kind(),
            InvalidTableFunctionInvocation,
            "{sql}"
        );
    }
}
