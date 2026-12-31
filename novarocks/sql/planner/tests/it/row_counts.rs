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
use novarocks_physical_plan::{NodeKind, TopNReduction};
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
                reduction,
                ..
            } => {
                let ties = match reduction {
                    TopNReduction::RowsWithTies => " with ties",
                    _ => "",
                };
                Some(format!("TopN {limit} after {offset}{ties}, {phase:?}"))
            }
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
    for (fetch, k, m) in [
        (
            "SELECT a FROM t ORDER BY b OFFSET 1 ROW FETCH NEXT 2 ROWS ONLY",
            2,
            1,
        ),
        (
            "SELECT a FROM t ORDER BY b OFFSET 3 ROWS FETCH FIRST ROW ONLY",
            1,
            3,
        ),
    ] {
        assert_eq!(
            row_steps(fetch),
            [
                format!("Limit Some({k}) after {m}, OrderedFinal"),
                format!("TopN {} after 0, Partial", k + m),
            ]
        );
    }
}

#[test]
fn fetch_with_ties_keeps_peers_in_every_step_it_prunes() {
    for (ties, limit, count, offset) in [
        (
            "SELECT a FROM t ORDER BY b OFFSET 1 ROW FETCH NEXT 2 ROWS WITH TIES",
            "SELECT a FROM t ORDER BY b OFFSET 1 LIMIT 2",
            2,
            1,
        ),
        (
            "SELECT a FROM t ORDER BY b % 2, a FETCH FIRST ROW WITH TIES",
            "SELECT a FROM t ORDER BY b % 2, a LIMIT 1",
            1,
            0,
        ),
    ] {
        let prefix = count + offset;
        assert_eq!(
            row_steps(ties),
            [
                format!("TopN {count} after {offset} with ties, Final"),
                format!("TopN {prefix} after 0 with ties, Partial"),
            ],
            "{ties}"
        );
        assert_eq!(
            row_steps(limit),
            [
                format!("Limit Some({count}) after {offset}, OrderedFinal"),
                format!("TopN {prefix} after 0, Partial"),
            ],
            "{limit}"
        );
    }
}

/// The number of peers is unknown, so a cut of each input has no estimated
/// benefit. Every cut that the plan has still keeps the peers.
#[test]
fn a_union_with_ties_never_cuts_an_input_exactly() {
    let steps = row_steps(
        "SELECT a FROM t UNION ALL SELECT b FROM t ORDER BY 1 FETCH FIRST 2 ROWS WITH TIES",
    );
    assert!(!steps.is_empty());
    assert!(
        steps.iter().all(|step| step.contains(" with ties")),
        "{steps:?}"
    );
}

#[test]
fn an_exact_inner_cut_stays_below_an_outer_limit_with_ties() {
    let steps = row_steps(
        "SELECT a FROM (SELECT a FROM t ORDER BY a FETCH FIRST 3 ROWS ONLY) AS cut \
         ORDER BY a FETCH FIRST 3 ROWS WITH TIES",
    );
    assert_eq!(
        steps,
        [
            "Limit Some(3) after 0, OrderedFinal",
            "TopN 3 after 0 with ties, Single",
            "TopN 3 after 0, Partial",
        ]
    );
}

#[test]
fn the_largest_counts_stay_apart_and_exact() {
    let max = i64::MAX;
    assert_eq!(
        row_steps(&format!(
            "SELECT a FROM t ORDER BY b OFFSET {max} ROWS FETCH NEXT {max} ROWS ONLY"
        )),
        [
            format!("Limit Some({max}) after {max}, OrderedFinal"),
            format!("TopN {} after 0, Partial", u64::MAX - 1),
        ]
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
    use AnalyzeErrorKind::{
        MissingOrderBy, NumericOutOfRange, UnknownColumn, UnsupportedExpression,
    };
    for (sql, kind, at, message) in [
        (
            "SELECT 1 FETCH FIRST 0 ROWS ONLY",
            NumericOutOfRange,
            "FETCH",
            "FETCH FIRST row count must be positive (actual value: 0)",
        ),
        (
            "SELECT 1 FETCH FIRST 1 ROW WITH TIES",
            MissingOrderBy,
            "FETCH",
            "FETCH FIRST WITH TIES clause requires ORDER BY",
        ),
        // An ordered input does not order this query.
        (
            "SELECT x FROM (SELECT 1 AS x ORDER BY 1) t FETCH FIRST 1 ROW WITH TIES",
            MissingOrderBy,
            "FETCH",
            "FETCH FIRST WITH TIES clause requires ORDER BY",
        ),
        // The count is checked before the missing order.
        (
            "SELECT 1 FETCH FIRST 0 ROWS WITH TIES",
            NumericOutOfRange,
            "FETCH",
            "FETCH FIRST row count must be positive (actual value: 0)",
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

#[test]
fn physical_topn_requires_conversion_and_the_effective_split_permission() {
    use novarocks_physical_plan::{LimitPhase, TopNPhase};
    use novarocks_sql_testkit::{fixture_optimizer_settings, try_sql_source_with_optimizer_in};
    let sql = "SELECT a FROM fixture.source ORDER BY a OFFSET 2 LIMIT 7";
    for (rule, session, workers) in [
        ("", None, None),
        ("", Some(true), Some(1)),
        ("", Some(false), Some(3)),
        ("SplitTopN", Some(true), Some(3)),
        ("SortLimitToTopN", None, None),
        ("TopNToPhysical", None, None),
        ("PushTopNThroughProject", None, Some(3)),
        ("PushTopNThroughSetOp", None, None),
        ("PushTopNThroughJoin", None, None),
        ("PushDownTopNToPreAgg", None, None),
    ] {
        let mut settings = fixture_optimizer_settings();
        settings.use_partial_topn = session;
        settings.cost_estimation_worker_count = workers;
        if !rule.is_empty() {
            settings.disabled_rules.push(rule.into());
        }
        let source = try_sql_source_with_optimizer_in(
            installed![Aggregate, Numeric, Value],
            sql,
            &[Field::new("a", DataType::Int32, true)],
            Default::default(),
            settings,
        )
        .unwrap_or_else(|error| panic!("{rule} {session:?}: {error:?}"));
        let plan = source.plan();
        let nodes = || plan.fragments().values().flat_map(|f| f.nodes().values());
        let convert = !matches!(rule, "TopNToPhysical" | "SortLimitToTopN");
        let split = convert && session != Some(false) && rule != "SplitTopN";
        assert_eq!(
            plan.edges()
                .values()
                .filter(|edge| edge.merge_keys.is_some())
                .count(),
            // A complete order is built where its rows are, too.
            usize::from(split || !convert),
            "{rule} {session:?}"
        );
        assert_eq!(
            nodes().any(|n| matches!(n.kind, NodeKind::Sort { .. })),
            !convert,
            "{rule} {session:?}"
        );
        if split {
            assert!(nodes().any(|n| matches!(
                n.kind,
                NodeKind::TopN {
                    phase: TopNPhase::Partial,
                    limit: 9,
                    offset: 0,
                    ..
                }
            )));
            assert!(nodes().any(|n| matches!(
                n.kind,
                NodeKind::Limit {
                    phase: LimitPhase::OrderedFinal,
                    limit: Some(7),
                    offset: 2
                }
            )));
            assert_eq!(
                nodes()
                    .filter(|n| matches!(n.kind, NodeKind::TopN { .. }))
                    .count(),
                1
            );
        } else if convert {
            assert!(nodes().any(|n| matches!(
                n.kind,
                NodeKind::TopN {
                    phase: TopNPhase::Single,
                    limit: 7,
                    offset: 2,
                    ..
                }
            )));
            assert!(!nodes().any(|n| matches!(
                n.kind,
                NodeKind::TopN {
                    phase: TopNPhase::Partial,
                    ..
                }
            )));
        } else {
            assert!(!nodes().any(|n| matches!(n.kind, NodeKind::TopN { .. })));
            assert!(nodes().any(|n| matches!(
                n.kind,
                NodeKind::Limit {
                    phase: LimitPhase::Single,
                    limit: Some(7),
                    offset: 2
                }
            )));
        }
    }
}
