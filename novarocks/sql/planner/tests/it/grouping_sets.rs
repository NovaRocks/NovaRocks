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
use novarocks_physical_plan::{
    AggregateGrouping, AggregatePhase, Distribution, NodeKind, PhysicalNode, PhysicalPlan,
};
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
        installed![Aggregate, Collection, Numeric, Value],
        sql,
        &[
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ],
    );
    read(compiled.plan())
}

fn nodes(plan: &PhysicalPlan) -> impl Iterator<Item = &PhysicalNode> {
    plan.fragments()
        .values()
        .flat_map(|fragment| fragment.nodes().values())
}

/// The keys that each grouping set keeps, by their position among all keys.
#[track_caller]
fn sets(grouping: &str) -> Vec<Vec<usize>> {
    let sql = format!("SELECT count(*) FROM t {grouping}");
    with_plan(&sql, |plan| {
        let mut repeats = nodes(plan).filter_map(|node| match &node.kind {
            NodeKind::Repeat {
                rollup_keys,
                grouping_sets,
                grouping_outputs,
                ..
            } => Some((rollup_keys, grouping_sets, grouping_outputs)),
            _ => None,
        });
        let (keys, sets, outputs) = repeats.next().unwrap_or_else(|| panic!("{sql}: no Repeat"));
        assert!(repeats.next().is_none(), "{sql}");
        // The ordinal of the set travels even without a grouping() call.
        assert_eq!(
            outputs
                .iter()
                .filter(|output| output.arguments.is_empty())
                .count(),
            1,
            "{sql}"
        );
        sets.iter()
            .map(|set| {
                set.iter()
                    .map(|value| keys.iter().position(|key| key == value).unwrap())
                    .collect()
            })
            .collect()
    })
}

#[test]
fn elements_combine_by_the_columns_that_they_bind() {
    for (grouping, expected) in [
        (
            "GROUP BY a, ROLLUP(b), GROUPING SETS((b), ())",
            vec![vec![0, 1], vec![0, 1], vec![0, 1], vec![0]],
        ),
        (
            "GROUP BY DISTINCT a, ROLLUP(b), GROUPING SETS((b), ())",
            vec![vec![0, 1], vec![0]],
        ),
        // One column under two names is one key.
        ("GROUP BY ROLLUP(a, t.a)", vec![vec![0], vec![0], vec![]]),
        ("GROUP BY CUBE(a, t.a)", vec![vec![0], vec![]]),
        (
            "GROUP BY ROLLUP((a, b), a)",
            vec![vec![0, 1], vec![0, 1], vec![]],
        ),
        (
            "GROUP BY CUBE(a, b)",
            vec![vec![0, 1], vec![1], vec![0], vec![]],
        ),
        (
            "GROUP BY GROUPING SETS((a), (a), ())",
            vec![vec![0], vec![0], vec![]],
        ),
        ("GROUP BY ()", vec![vec![]]),
    ] {
        assert_eq!(sets(grouping), expected, "{grouping}");
    }
}

#[test]
fn an_empty_plain_element_adds_no_set() {
    with_plan("SELECT a, count(*) FROM t GROUP BY (), a", |plan| {
        assert!(!nodes(plan).any(|node| matches!(node.kind, NodeKind::Repeat { .. })));
    });
}

/// Aggregate stages from their input on, with the count of their empty groups.
fn stages(plan: &PhysicalPlan) -> Vec<(AggregateGrouping, usize, bool, Vec<AggregatePhase>)> {
    let mut stages: Vec<_> = nodes(plan)
        .filter_map(|node| match &node.kind {
            NodeKind::Aggregate {
                calls,
                grouping,
                empty_groups,
                ..
            } => Some((
                *grouping,
                empty_groups.len(),
                node.required_inputs
                    .iter()
                    .all(|input| input.distribution == Distribution::Singleton),
                calls
                    .iter()
                    .map(|call| call.binding.phase)
                    .collect::<Vec<_>>(),
            )),
            _ => None,
        })
        .collect();
    stages.sort_by_key(|(grouping, ..)| *grouping == AggregateGrouping::Complete);
    stages
}

#[test]
fn only_the_stage_that_reads_rows_starts_empty_groups() {
    with_plan(
        "SELECT a, count(*), sum(b) FROM t GROUP BY GROUPING SETS((a), (), ())",
        |plan| {
            let stages = stages(plan);
            let [
                (AggregateGrouping::Partial, 2, _, partial),
                (AggregateGrouping::Complete, 0, singleton, complete),
            ] = stages.as_slice()
            else {
                panic!("unexpected stages: {stages:?}");
            };
            assert!(
                partial
                    .iter()
                    .all(|phase| *phase == AggregatePhase::Partial)
            );
            assert!(complete.iter().all(|phase| *phase == AggregatePhase::Final));
            // The totals do not gather the detail groups.
            assert!(!singleton, "{stages:?}");
        },
    );
}

#[test]
fn distinct_calls_with_an_empty_set_read_all_rows_in_one_place() {
    let distinct = "SELECT a, array_agg(DISTINCT b), count(*) FROM t";
    with_plan(
        &format!("{distinct} GROUP BY GROUPING SETS((a), (), ())"),
        |plan| {
            let stages = stages(plan);
            let [(AggregateGrouping::Complete, 2, true, phases)] = stages.as_slice() else {
                panic!("unexpected stages: {stages:?}");
            };
            assert!(phases.iter().all(|phase| *phase == AggregatePhase::Single));
        },
    );
    with_plan(
        &format!("{distinct} GROUP BY GROUPING SETS((a), (a, b))"),
        |plan| {
            for (_, empty_groups, ..) in stages(plan) {
                assert_eq!(empty_groups, 0);
            }
        },
    );
}

#[test]
fn empty_groups_hold_what_repeat_writes_for_their_set() {
    let groups = with_plan(
        "SELECT a, grouping(b, a), count(*) FROM t GROUP BY GROUPING SETS((a, b), (), (b), ())",
        |plan| {
            nodes(plan)
                .filter_map(|node| match &node.kind {
                    NodeKind::Aggregate { empty_groups, .. } if !empty_groups.is_empty() => {
                        Some(empty_groups.clone())
                    }
                    _ => None,
                })
                .collect::<Vec<_>>()
        },
    );
    let [groups] = groups.as_slice() else {
        panic!("one stage starts the groups: {groups:?}");
    };
    // The keys a and b, the mask of grouping(b, a), and the set ordinal.
    let mut constants = groups
        .iter()
        .map(|group| group.iter().flatten().copied().collect::<Vec<_>>())
        .collect::<Vec<_>>();
    constants.sort();
    assert_eq!(constants, [[3, 1], [3, 3]]);
    assert!(
        groups
            .iter()
            .all(|group| group.iter().filter(|value| value.is_none()).count() == 2)
    );
}

#[test]
fn the_mask_of_an_empty_group_fills_bigint_at_the_widest_call() {
    for (arguments, mask) in [(62, (1_i64 << 62) - 1), (63, i64::MAX)] {
        let sql = format!(
            "SELECT grouping({}), count(*) FROM t GROUP BY GROUPING SETS((a), ())",
            vec!["a"; arguments].join(", ")
        );
        let groups = with_plan(&sql, |plan| {
            nodes(plan)
                .find_map(|node| match &node.kind {
                    NodeKind::Aggregate { empty_groups, .. } if !empty_groups.is_empty() => Some(
                        empty_groups
                            .iter()
                            .map(|group| group.to_vec())
                            .collect::<Vec<_>>(),
                    ),
                    _ => None,
                })
                .expect("a stage starts the empty group")
        });
        // The key a, the mask, and the ordinal of the empty set.
        assert_eq!(groups, [[None, Some(mask), Some(1)]], "{arguments}");
    }
}

#[test]
fn keys_beyond_a_machine_word_keep_their_sets() {
    let columns = (0..70).map(|index| format!("c{index}")).collect::<Vec<_>>();
    let outputs = columns
        .iter()
        .enumerate()
        .map(|(index, column)| format!("a + {index} AS {column}"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "SELECT c0, c69, count(*) FROM (SELECT {outputs} FROM t) s GROUP BY GROUPING SETS(({}), (c69))",
        columns[..69].join(", ")
    );
    with_plan(&sql, |plan| {
        let sizes = nodes(plan)
            .find_map(|node| match &node.kind {
                NodeKind::Repeat { grouping_sets, .. } => Some(
                    grouping_sets
                        .iter()
                        .map(|set| set.len())
                        .collect::<Vec<_>>(),
                ),
                _ => None,
            })
            .expect("a Repeat");
        assert_eq!(sizes, [69, 1]);
    });
}

#[track_caller]
fn rejection(grouping: &str) -> (String, AnalyzeError) {
    let sql = format!("SELECT count(*) FROM (VALUES (1, 2)) t(a, b) {grouping}");
    let query = parse_query(&sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    match analyze_query(
        query,
        &SqlPlannerTableSnapshot::new(&EmptyCatalog),
        &bundle_metadata(&[&Aggregate, &Numeric, &Value]),
        SqlCompileControl::unbounded(),
    ) {
        Err(SqlCompileError::Analyze(error)) => (sql, error),
        Err(error) => panic!("{sql}: expected an analysis error, got {error:?}"),
        Ok(_) => panic!("{sql}: expected a rejection"),
    }
}

#[test]
fn the_limit_counts_written_sets_before_any_key_is_bound() {
    let repeated = |count: usize| vec!["a"; count].join(", ");
    assert_eq!(
        sets(&format!("GROUP BY DISTINCT CUBE({})", repeated(11))).len(),
        2
    );
    let tail = |prefix: &str| {
        let columns = (0..10).map(|index| format!("missing{index}"));
        format!(
            "GROUP BY {prefix}, CUBE({})",
            columns.collect::<Vec<_>>().join(", ")
        )
    };
    for (grouping, message) in [
        (
            format!("GROUP BY DISTINCT CUBE({})", repeated(12)),
            "GROUP BY has 4096 grouping sets but can contain at most 2048",
        ),
        (
            format!("GROUP BY CUBE({})", repeated(31)),
            "GROUP BY has more than 2147483647 grouping sets but can contain at most 2048",
        ),
        (
            tail("GROUPING SETS((a), (b), ())"),
            "GROUP BY has 3072 grouping sets but can contain at most 2048",
        ),
    ] {
        let (sql, error) = rejection(&grouping);
        assert_eq!(error.kind(), AnalyzeErrorKind::TooManyGroupingSets, "{sql}");
        assert_eq!(error.message(), message, "{sql}");
        assert_eq!(
            error.span().unwrap().start(),
            sql.find("GROUP BY ").unwrap() + "GROUP BY ".len()
        );
    }
    // 2048 sets pass the limit, so the unknown column is the first problem.
    let (sql, error) = rejection(&tail("GROUPING SETS((a), ())"));
    assert_eq!(error.kind(), AnalyzeErrorKind::UnknownColumn, "{sql}");
}

#[test]
fn complex_elements_accept_only_columns() {
    for (grouping, kind, message) in [
        (
            "GROUP BY ROLLUP(a + 1)",
            AnalyzeErrorKind::InvalidColumnReference,
            "GROUP BY expression must be a column reference: (a + 1)",
        ),
        (
            "GROUP BY CUBE(1)",
            AnalyzeErrorKind::InvalidColumnReference,
            "GROUP BY expression must be a column reference: 1",
        ),
        (
            "GROUP BY AUTO, ROLLUP(a)",
            AnalyzeErrorKind::UnsupportedExpression,
            "GROUP BY AUTO cannot be combined with other grouping elements",
        ),
    ] {
        let (sql, error) = rejection(grouping);
        assert_eq!(error.kind(), kind, "{sql}: {error}");
        assert_eq!(error.message(), message, "{sql}");
    }
    // Plain elements beside them keep expressions and ordinals.
    assert_eq!(sets("GROUP BY a + 1, ROLLUP(b)"), [vec![0, 1], vec![0]]);
}
