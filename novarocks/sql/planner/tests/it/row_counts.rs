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
use novarocks_functions::testkit::bundle_metadata;
use novarocks_physical_plan::NodeKind;
use novarocks_sql::analyze_error::{AnalyzeError, AnalyzeErrorKind};
use novarocks_sql::compiler::{SqlCompileControl, SqlCompileError, SqlPlannerTableSnapshot};
use novarocks_sql::testkit::EmptyCatalog;
use novarocks_sql_parser::parser::parse_query;
use novarocks_sql_testkit::sql_source_with_declared_fields_in;

use crate::fixtures::analyze_query;
use crate::fixtures::authors::{Aggregate, Numeric, Value};

/// Every node of the plan that orders or counts rows.
#[track_caller]
fn row_steps(sql: &str) -> Vec<String> {
    let compiled = sql_source_with_declared_fields_in(
        installed![Aggregate, Numeric, Value],
        sql,
        &[
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ],
    );
    let mut steps = compiled
        .plan()
        .fragments()
        .values()
        .flat_map(|fragment| fragment.nodes().values())
        .filter_map(|node| match &node.kind {
            NodeKind::TopN {
                limit,
                offset,
                phase,
                ..
            } => Some(format!("TopN {limit} after {offset}, {phase:?}")),
            NodeKind::Limit {
                limit,
                offset,
                phase,
            } => Some(format!("Limit {limit:?} after {offset}, {phase:?}")),
            NodeKind::Sort { .. } => Some("Sort".to_owned()),
            _ => None,
        })
        .collect::<Vec<_>>();
    steps.sort();
    steps
}

#[test]
fn fetch_first_only_plans_the_same_steps_as_limit() {
    for (fetch, limit) in [
        (
            "SELECT a FROM t ORDER BY b OFFSET 1 ROW FETCH NEXT 2 ROWS ONLY",
            "SELECT a FROM t ORDER BY b OFFSET 1 LIMIT 2",
        ),
        (
            "SELECT a FROM t ORDER BY b FETCH FIRST 2 ROWS ONLY",
            "SELECT a FROM t ORDER BY b LIMIT 2",
        ),
        // The count is one if it is not written.
        (
            "SELECT a FROM t ORDER BY b OFFSET 3 ROWS FETCH FIRST ROW ONLY",
            "SELECT a FROM t ORDER BY b OFFSET 3 LIMIT 1",
        ),
        (
            "SELECT a FROM t OFFSET 1 ROW FETCH NEXT ROWS ONLY",
            "SELECT a FROM t OFFSET 1 LIMIT 1",
        ),
        // Each query has its own clause.
        (
            "(SELECT a FROM t ORDER BY b FETCH FIRST 5 ROWS ONLY) ORDER BY a FETCH FIRST 2 ROWS ONLY",
            "(SELECT a FROM t ORDER BY b LIMIT 5) ORDER BY a LIMIT 2",
        ),
        (
            "SELECT a FROM t UNION ALL SELECT b FROM t ORDER BY 1 FETCH FIRST 2 ROWS ONLY",
            "SELECT a FROM t UNION ALL SELECT b FROM t ORDER BY 1 LIMIT 2",
        ),
    ] {
        let steps = row_steps(fetch);
        assert!(!steps.is_empty(), "{fetch}");
        assert_eq!(steps, row_steps(limit), "{fetch}");
    }
}

#[test]
fn the_largest_counts_stay_apart_and_exact() {
    let max = i64::MAX;
    assert_eq!(
        row_steps(&format!(
            "SELECT a FROM t ORDER BY b OFFSET {max} ROWS FETCH NEXT {max} ROWS ONLY"
        )),
        [format!("TopN {max} after {max}, Single")]
    );
}

#[test]
fn limit_all_is_no_limit() {
    assert_eq!(row_steps("SELECT a FROM t ORDER BY b LIMIT ALL"), ["Sort"]);
}

#[track_caller]
fn rejection(sql: &str) -> AnalyzeError {
    let query = parse_query(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    match analyze_query(
        query,
        &SqlPlannerTableSnapshot::new(&EmptyCatalog),
        &bundle_metadata(&[&Aggregate, &Numeric, &Value]),
        SqlCompileControl::unbounded(),
    ) {
        Err(SqlCompileError::Analyze(error)) => error,
        Err(error) => panic!("{sql}: expected an analysis error, got {error:?}"),
        Ok(_) => panic!("{sql}: expected a rejection"),
    }
}

#[test]
fn rejected_row_counts_name_their_clause() {
    use AnalyzeErrorKind::{NumericOutOfRange, UnknownColumn, UnsupportedExpression};
    for (sql, kind, at, message) in [
        (
            "SELECT 1 FETCH FIRST 0 ROWS ONLY",
            NumericOutOfRange,
            "FETCH",
            "FETCH FIRST row count must be positive (actual value: 0)",
        ),
        (
            "SELECT 1 FETCH FIRST 1 ROW WITH TIES",
            UnsupportedExpression,
            "FETCH",
            "FETCH FIRST WITH TIES is not supported",
        ),
        // The query is checked before its row count.
        (
            "SELECT missing FROM (VALUES 1) t(x) FETCH FIRST 0 ROWS ONLY",
            UnknownColumn,
            "missing",
            "missing",
        ),
        // A marker outside a prepared statement has no value.
        (
            "SELECT 1 OFFSET ? FETCH FIRST ? ROWS ONLY",
            UnsupportedExpression,
            "? ROWS",
            "parameterized FETCH FIRST is not supported",
        ),
        (
            "SELECT 1 OFFSET 1 LIMIT ?",
            UnsupportedExpression,
            "?",
            "parameterized LIMIT is not supported",
        ),
        (
            "SELECT 1 OFFSET ?",
            UnsupportedExpression,
            "?",
            "parameterized OFFSET is not supported",
        ),
    ] {
        let error = rejection(sql);
        assert_eq!(error.kind(), kind, "{sql}: {error}");
        assert!(error.message().contains(message), "{sql}: {error}");
        assert_eq!(
            error.span().unwrap().start(),
            sql.find(at).unwrap(),
            "{sql}"
        );
    }
}
