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
//! Where the plan creates one global order, and which node merges it.
// Design: ADR-0471 (docs/adr/ADR-0471-merge-ordered-lanes-inside-each-task.md)
use arrow::datatypes::{DataType, Field};
use novarocks_physical_plan::{
    Fragment, LimitPhase, LocalExchange, NodeId, NodeKind, PhysicalPlan, SortMode, TopNPhase,
};
use novarocks_sql::compiler::{SessionOptimizerSettings, SqlAuthoredPhysicalPlan};
use novarocks_sql_testkit::{fixture_optimizer_settings, try_sql_source_with_dop_in};

#[derive(Clone, Copy)]
struct Switches {
    distributed_sort: Option<bool>,
    partial_topn: Option<bool>,
}

const DEFAULTS: Switches = Switches {
    distributed_sort: None,
    partial_topn: None,
};
const CENTRAL: Switches = Switches {
    distributed_sort: Some(false),
    ..DEFAULTS
};
const WHOLE_TOPN: Switches = Switches {
    partial_topn: Some(false),
    ..DEFAULTS
};

#[track_caller]
fn compile(sql: &str, switches: Switches) -> SqlAuthoredPhysicalPlan {
    try_sql_source_with_dop_in(
        installed![Window, Aggregate, Numeric, Value, Conversion],
        sql,
        &["a", "b", "k"].map(|name| Field::new(name, DataType::Int64, true)),
        Default::default(),
        SessionOptimizerSettings {
            distributed_sort: switches.distributed_sort,
            use_partial_topn: switches.partial_topn,
            ..fixture_optimizer_settings()
        },
        4,
    )
    .unwrap_or_else(|error| panic!("{sql}: {error:?}"))
}

fn step(kind: &NodeKind) -> Option<String> {
    Some(match kind {
        NodeKind::Sort { mode, .. } => match mode {
            SortMode::Lanes => "sort lanes".into(),
            SortMode::Global => "sort one".into(),
            SortMode::Analytic { known_prefix, .. } => format!("sort after {known_prefix}"),
            SortMode::PartitionTopN { .. } => "rank".into(),
        },
        NodeKind::TopN {
            phase,
            limit,
            offset,
            ..
        } => match phase {
            TopNPhase::Partial => format!("candidates {limit}"),
            TopNPhase::Single | TopNPhase::Final => format!("top {limit}+{offset}"),
        },
        NodeKind::Limit {
            phase,
            limit,
            offset,
        } => {
            let limit = limit.map_or("all".to_owned(), |limit| limit.to_string());
            match phase {
                LimitPhase::OrderedFinal => format!("merged limit {limit}+{offset}"),
                _ => format!("limit {limit}+{offset}"),
            }
        }
        NodeKind::LocalExchange(action) => match action {
            LocalExchange::Gather => "gather lanes".into(),
            LocalExchange::HashToLanes(_) => "hash lanes".into(),
            LocalExchange::BatchesToLanes => "spread".into(),
            LocalExchange::MergeLanes { limit: None, .. } => "merge lanes".into(),
            LocalExchange::MergeLanes {
                limit: Some(limit), ..
            } => format!("merge lanes {limit}"),
        },
        NodeKind::Window(_) => "window".into(),
        NodeKind::Aggregate { .. } => "aggregate".into(),
        NodeKind::Scan { .. } => "scan".into(),
        _ => return None,
    })
}

/// The ordering work on the path from the result down to its only scan.
fn path(plan: &PhysicalPlan) -> Vec<String> {
    fn walk(plan: &PhysicalPlan, fragment: &Fragment, node: NodeId, steps: &mut Vec<String>) {
        let node = &fragment.nodes()[&node];
        steps.extend(step(&node.kind));
        if let NodeKind::ExchangeSource { edge, .. } = &node.kind {
            let edge = &plan.edges()[edge];
            steps.push(if edge.merge_keys.is_some() {
                "ordered exchange".into()
            } else {
                "exchange".into()
            });
            let source = &plan.fragments()[&edge.source.fragment];
            walk(plan, source, source.root(), steps);
        }
        for input in &node.inputs {
            walk(plan, fragment, *input, steps);
        }
    }
    let result = plan
        .fragments()
        .values()
        .find(|fragment| {
            !plan
                .edges()
                .values()
                .any(|edge| edge.source.fragment == fragment.id())
        })
        .expect("one fragment returns the result");
    let mut steps = Vec::new();
    walk(plan, result, result.root(), &mut steps);
    steps
}

#[track_caller]
fn assert_path(sql: &str, switches: Switches, expected: &[&str]) {
    let source = compile(sql, switches);
    assert_eq!(path(source.plan()), expected, "{sql}");
}

#[test]
fn a_new_order_is_built_on_every_producer_unless_switched_off() {
    let sql = "SELECT a, b FROM fixture.source ORDER BY a DESC, b";
    assert_path(
        sql,
        DEFAULTS,
        &["ordered exchange", "merge lanes", "sort lanes", "scan"],
    );
    assert_path(sql, CENTRAL, &["sort one", "exchange", "scan"]);
    // The row-count switch has no say in a complete order.
    assert_path(
        sql,
        WHOLE_TOPN,
        &["ordered exchange", "merge lanes", "sort lanes", "scan"],
    );
}

#[test]
fn leading_rows_follow_their_own_switch() {
    let sql = "SELECT a FROM fixture.source ORDER BY a LIMIT 7 OFFSET 2";
    let sql = &sql.replace("LIMIT 7 OFFSET 2", "OFFSET 2 LIMIT 7");
    for switches in [DEFAULTS, CENTRAL] {
        assert_path(
            sql,
            switches,
            &[
                "merged limit 7+2",
                "ordered exchange",
                "merge lanes 9",
                "candidates 9",
                "scan",
            ],
        );
    }
    let whole = path(compile(sql, WHOLE_TOPN).plan());
    assert!(whole.contains(&"top 7+2".to_owned()), "{whole:?}");
    assert!(
        !whole
            .iter()
            .any(|step| step.starts_with("candidates") || step.starts_with("merge lanes")),
        "{whole:?}"
    );
}

#[test]
fn hidden_order_keys_cross_the_exchange_and_leave_after_the_cut() {
    // Two calls of a volatile function are two keys, even if they read alike.
    for (keys, rows, functions) in [
        ("abs(a), a", "OFFSET 1 LIMIT 2", 1),
        ("random(), random()", "LIMIT 4", 2),
    ] {
        let sql = format!("SELECT a FROM fixture.source ORDER BY {keys} {rows}");
        let source = compile(&sql, DEFAULTS);
        let plan = source.plan();
        let edge = plan
            .edges()
            .values()
            .find(|edge| edge.merge_keys.is_some())
            .expect("an ordered exchange");
        let merged = edge.merge_keys.as_ref().unwrap();
        for keys in [&merged.source, &merged.destination] {
            assert_eq!(keys.len(), 2, "{sql}");
            assert_ne!(keys[0].value, keys[1].value, "{sql}");
        }
        assert_eq!(edge.source.projection.len(), 1 + functions, "{sql}");
        assert_eq!(plan.result_port().unwrap().fields.len(), 1, "{sql}");
    }
}

#[test]
fn a_global_window_reads_the_shared_order_and_never_sorts_after_the_exchange() {
    let sql = "SELECT a, row_number() OVER (ORDER BY a) FROM fixture.source";
    assert_path(
        sql,
        DEFAULTS,
        &[
            "window",
            "ordered exchange",
            "merge lanes",
            "sort lanes",
            "scan",
        ],
    );
    assert_path(sql, CENTRAL, &["window", "sort one", "exchange", "scan"]);
}

#[test]
fn windows_that_extend_one_order_share_its_longest_keys() {
    let source = compile(
        "SELECT rank() OVER (ORDER BY a), sum(k) OVER (ORDER BY a, b) FROM fixture.source",
        DEFAULTS,
    );
    let steps = path(source.plan());
    assert_eq!(
        steps.iter().filter(|step| step.starts_with("sort")).count(),
        1,
        "{steps:?}"
    );
    let keys = source
        .plan()
        .edges()
        .values()
        .find_map(|edge| edge.merge_keys.as_ref())
        .expect("an ordered exchange");
    assert_eq!(keys.destination.len(), 2);
}

#[test]
fn a_query_order_reuses_the_order_its_window_already_has() {
    let source = compile(
        "SELECT a, b, row_number() OVER (ORDER BY a, b) FROM fixture.source ORDER BY a",
        DEFAULTS,
    );
    let steps = path(source.plan());
    assert_eq!(
        steps.iter().filter(|step| step.starts_with("sort")).count(),
        1,
        "{steps:?}"
    );
}

#[test]
fn a_different_outer_order_completes_the_stream_without_a_second_exchange() {
    let steps = path(
        compile(
            "SELECT a, b, row_number() OVER (ORDER BY a) FROM fixture.source ORDER BY a, b",
            DEFAULTS,
        )
        .plan(),
    );
    assert_eq!(
        steps
            .iter()
            .filter(|step| *step == "ordered exchange")
            .count(),
        1,
        "{steps:?}"
    );
    assert!(steps.contains(&"sort after 1".to_owned()), "{steps:?}");
}
