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

//! Compare the authored exchanges and complete window signatures.
use arrow::datatypes::{DataType, Field};
use novarocks_physical_plan::{Distribution, NodeKind, NullOrdering, SortDirection};
use novarocks_sql::compiler::{SessionOptimizerSettings, SqlAuthoredPhysicalPlan};
use novarocks_sql_testkit::{
    fixture_optimizer_settings, sql_source_with_declared_fields_in,
    try_sql_source_with_optimizer_in,
};

fn compile(sql: &str) -> SqlAuthoredPhysicalPlan {
    sql_source_with_declared_fields_in(
        installed![Window, Aggregate, Numeric, Conversion],
        sql,
        &["a", "b", "k"].map(|name| Field::new(name, DataType::Int64, true)),
    )
}

fn compile_in(sql: &str, skip_redundant_sort: Option<bool>) -> SqlAuthoredPhysicalPlan {
    try_sql_source_with_optimizer_in(
        installed![Window, Aggregate, Numeric, Conversion],
        sql,
        &["a", "b", "k"].map(|name| Field::new(name, DataType::Int64, true)),
        Default::default(),
        SessionOptimizerSettings {
            skip_redundant_sort,
            ..fixture_optimizer_settings()
        },
    )
    .unwrap()
}

fn hash_widths(source: &SqlAuthoredPhysicalPlan) -> Vec<usize> {
    source
        .plan()
        .edges()
        .values()
        .filter_map(|edge| match &edge.partitioning.source {
            Distribution::Hash { keys, .. } => Some(keys.len()),
            _ => None,
        })
        .collect()
}

#[test]
fn optimize_top_n_ranking_controls_only_the_ordered_window_limit() {
    use novarocks_physical_plan::{PartitionTopNType, SortMode};

    for enabled in [false, true] {
        for order in ["ORDER BY b DESC", ""] {
            let sql = format!(
                "SELECT a,b FROM (SELECT a,b,row_number() OVER (PARTITION BY a {order}) AS n
                 FROM fixture.source) s WHERE n <= 1"
            );
            let source = try_sql_source_with_optimizer_in(
                installed![Window, Aggregate, Numeric, Value, Conversion],
                &sql,
                &["a", "b"].map(|name| Field::new(name, DataType::Int64, true)),
                Default::default(),
                SessionOptimizerSettings {
                    optimize_top_n_ranking: Some(enabled),
                    use_partial_topn: Some(!enabled),
                    ..fixture_optimizer_settings()
                },
            )
            .unwrap();
            let mut nodes = source
                .plan()
                .fragments()
                .values()
                .flat_map(|fragment| fragment.nodes().values());
            if order.is_empty() {
                let limit = nodes.find_map(|node| match &node.kind {
                    NodeKind::RowNumber(row) => row.limit,
                    _ => None,
                });
                assert_eq!(limit, std::num::NonZeroU64::new(1));
            } else {
                assert!(
                    nodes
                        .clone()
                        .any(|node| matches!(node.kind, NodeKind::Window(_)))
                );
                let mode = nodes
                    .find_map(|node| match &node.kind {
                        NodeKind::Sort { mode, .. } => Some(mode),
                        _ => None,
                    })
                    .expect("ranking over an unordered scan needs a sort");
                if enabled {
                    assert!(matches!(
                        mode,
                        SortMode::PartitionTopN {
                            kind: PartitionTopNType::RowNumber,
                            limit: 1,
                            ..
                        }
                    ));
                } else {
                    assert!(matches!(mode, SortMode::Analytic { .. }));
                }
            }
        }
    }
}

#[test]
fn non_adjacent_calls_share_the_input_order_but_keep_their_frames() {
    let source = compile(
        "SELECT sum(k) OVER (PARTITION BY a ORDER BY b),
        row_number() OVER (PARTITION BY b ORDER BY a DESC),
        sum(k) OVER (PARTITION BY a ORDER BY b RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
        rank() OVER (PARTITION BY a ORDER BY b DESC) FROM fixture.source",
    );
    assert_eq!(hash_widths(&source), [1, 1]);
    let mut calls = Vec::new();
    for node in source
        .plan()
        .fragments()
        .values()
        .flat_map(|f| f.nodes().values())
    {
        if let NodeKind::Window(w) = &node.kind {
            calls.push(w.calls.len());
            assert_eq!(w.partition_by[0].null_ordering, NullOrdering::First);
            assert_eq!(w.order_by[0].null_ordering, NullOrdering::Last);
            if w.calls.len() == 2 {
                assert_eq!(w.order_by[0].direction, SortDirection::Ascending);
                assert_eq!(
                    w.calls.iter().filter(|call| call.frame.is_some()).count(),
                    1
                );
            }
        }
    }
    calls.sort_unstable();
    assert_eq!(calls, [1, 1, 2]);
}

#[test]
fn a_partition_prefix_serves_the_longer_group_before_the_global_window() {
    let source = compile(
        "SELECT row_number() OVER (), rank() OVER (PARTITION BY a, b ORDER BY k),
        row_number() OVER (PARTITION BY a ORDER BY b NULLS FIRST) FROM fixture.source",
    );
    assert_eq!(hash_widths(&source), [1]);
    let mut widths = Vec::new();
    for node in source
        .plan()
        .fragments()
        .values()
        .flat_map(|f| f.nodes().values())
    {
        if let NodeKind::Window(w) = &node.kind {
            widths.push(w.partition_by.len());
            match w.partition_by.len() {
                0 => assert_eq!(node.output_properties.distribution, Distribution::Singleton),
                _ => assert!(
                    matches!(&node.output_properties.distribution, Distribution::Hash {keys,..} if keys.len()==1)
                ),
            }
        }
    }
    widths.sort_unstable();
    assert_eq!(widths, [0, 1, 2]);
}

#[test]
fn constant_keys_stay_in_the_partition_prefix_only() {
    for (keys, width, hashes) in [
        ("NULL, k", 2, vec![1]),
        ("7, k", 2, vec![1]),
        ("NULL", 1, vec![]),
        ("7", 1, vec![]),
    ] {
        let source = compile(&format!(
            "SELECT rank() OVER (PARTITION BY {keys} ORDER BY b DESC NULLS FIRST) FROM fixture.source"
        ));
        assert_eq!(hash_widths(&source), hashes, "{keys}");
        let node = source
            .plan()
            .fragments()
            .values()
            .flat_map(|f| f.nodes().values())
            .find(|n| matches!(n.kind, NodeKind::Window(_)))
            .unwrap();
        let NodeKind::Window(w) = &node.kind else {
            unreachable!()
        };
        assert_eq!(w.partition_by.len(), width);
        assert_eq!(w.order_by[0].direction, SortDirection::Descending);
        assert_eq!(w.order_by[0].null_ordering, NullOrdering::First);
        assert_eq!(node.output_properties.ordering.len(), width + 1);
    }
}

#[test]
fn inherited_and_trailing_order_keys_share_the_named_projection() {
    let source = compile(
        "SELECT row_number() OVER w AS r FROM fixture.source
        WINDOW w AS (PARTITION BY a + 1 ORDER BY b + 2), w2 AS (w)
        ORDER BY rank() OVER w2",
    );
    let windows: Vec<_> = source
        .plan()
        .fragments()
        .values()
        .flat_map(|f| f.nodes().values())
        .filter_map(|node| {
            if let NodeKind::Window(w) = &node.kind {
                Some(w.calls.len())
            } else {
                None
            }
        })
        .collect();
    assert_eq!(windows, [2]);
}

#[test]
fn volatile_order_keys_share_only_the_original_named_occurrence() {
    for (sql, expected) in [
        (
            "SELECT row_number() OVER w, rank() OVER w2 FROM fixture.source WINDOW w AS (ORDER BY random()), w2 AS (w)",
            vec![2],
        ),
        (
            "SELECT row_number() OVER (ORDER BY random()), rank() OVER (ORDER BY random()) FROM fixture.source",
            vec![1, 1],
        ),
    ] {
        let source = compile(sql);
        let calls: Vec<_> = source
            .plan()
            .fragments()
            .values()
            .flat_map(|f| f.nodes().values())
            .filter_map(|node| match &node.kind {
                NodeKind::Window(w) => Some(w.calls.len()),
                _ => None,
            })
            .collect();
        assert_eq!(calls, expected, "{sql}");
    }
}

#[test]
fn map_payload_is_legal_but_no_ordering_port_accepts_a_map_key() {
    use novarocks_sql::{
        analyze_error::AnalyzeErrorKind,
        compiler::{SqlCompileError, SqlCompileProgressError},
    };
    use novarocks_sql_testkit::try_sql_source_with_declared_fields_in;
    let fields = [
        Field::new("k", DataType::Int64, false),
        Field::new(
            "m",
            DataType::Map(
                std::sync::Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Field::new("key", DataType::Int64, false),
                            Field::new("value", DataType::Int64, true),
                        ]
                        .into(),
                    ),
                    false,
                )),
                false,
            ),
            true,
        ),
    ];
    let compile = |sql: &str| {
        try_sql_source_with_declared_fields_in(installed![Window, Aggregate], sql, &fields)
    };
    compile("SELECT m FROM fixture.source ORDER BY k").unwrap();
    for sql in [
        "SELECT k FROM fixture.source ORDER BY m",
        "SELECT rank() OVER (ORDER BY m) FROM fixture.source",
        "SELECT count(*) OVER (PARTITION BY m) FROM fixture.source",
        "SELECT array_agg(k ORDER BY m) FROM fixture.source",
        "SELECT array_agg(k ORDER BY m) OVER () FROM fixture.source",
        "SELECT sum(k ORDER BY m) FROM fixture.source",
    ] {
        let failure = compile(sql).unwrap_err();
        let SqlCompileProgressError::Compile(SqlCompileError::Analyze(error)) = failure else {
            panic!("{sql}: expected an analysis failure, got {failure:?}");
        };
        assert_eq!(
            error.kind(),
            AnalyzeErrorKind::TypeMismatch,
            "{sql}: {error}"
        );
        assert!(error.message().contains("orderable"), "{sql}: {error}");
    }
}

#[test]
fn window_ordering_reuses_only_the_matching_null_position() {
    // By default the inner order is skipped and the window orders its own input.
    for (inner, skip, sorts) in [
        ("ASC NULLS FIRST", Some(false), 1),
        ("ASC", Some(false), 2),
        ("ASC NULLS FIRST", None, 1),
        ("ASC", None, 1),
    ] {
        let source = compile_in(
            &format!(
                "SELECT sum(k) OVER (ORDER BY a ASC NULLS FIRST ROWS UNBOUNDED PRECEDING)
                 FROM (SELECT a, k FROM fixture.source ORDER BY a {inner}) t"
            ),
            skip,
        );
        let actual: Vec<_> = source
            .plan()
            .fragments()
            .values()
            .flat_map(|fragment| fragment.nodes().values())
            .filter_map(|node| match &node.kind {
                NodeKind::Sort { order_by, .. } => Some(order_by[0].null_ordering),
                _ => None,
            })
            .collect();
        assert_eq!(actual.len(), sorts, "{inner} {skip:?}: {actual:?}");
        assert!(actual.contains(&NullOrdering::First));
        assert_eq!(actual.contains(&NullOrdering::Last), sorts == 2);
    }
}

#[test]
fn gather_below_a_window_carries_the_full_grouping_layout() {
    let source = compile("SELECT sum(a) OVER () FROM fixture.source GROUP BY a, b");
    // The window only reads a, but both keys still determine the grouped rows.
    let gather = source
        .plan()
        .edges()
        .values()
        .find(|edge| edge.partitioning.destination == Distribution::Singleton)
        .unwrap();
    assert_eq!(gather.source.projection.len(), 2);
    assert_eq!(gather.destination.receive_mapping.len(), 2);
    assert_eq!(source.plan().result_port().unwrap().fields.len(), 1);
    let (fragment, window) = source
        .plan()
        .fragments()
        .values()
        .find_map(|fragment| {
            fragment.nodes().values().find_map(|node| match &node.kind {
                NodeKind::Window(_) => Some((fragment, node)),
                _ => None,
            })
        })
        .expect("global window");
    // Both keys distinguish groups. The window appends the sum before projection.
    assert_eq!(window.output.columns.len(), 3);
    let root = &fragment.nodes()[&fragment.root()];
    assert_eq!(root.output.columns.as_ref(), &window.output.columns[2..]);
}

#[test]
fn window_output_is_trimmed_once_by_its_parent_project() {
    let source = compile(
        "SELECT sum(k) OVER (ORDER BY a NULLS FIRST ROWS UNBOUNDED PRECEDING) AS running_sum
         FROM (SELECT a, k FROM fixture.source ORDER BY a NULLS FIRST) t",
    );
    let (fragment, window) = source
        .plan()
        .fragments()
        .values()
        .find_map(|fragment| {
            fragment.nodes().values().find_map(|node| match &node.kind {
                NodeKind::Window(_) => Some((fragment, node)),
                _ => None,
            })
        })
        .unwrap();
    let project = &fragment.nodes()[&fragment.root()];
    assert!(matches!(project.kind, NodeKind::Project { .. }));
    assert_eq!(project.inputs.as_ref(), &[window.id]);
    assert_eq!(window.output.columns.len(), 3);
    assert_eq!(project.output.columns.as_ref(), &window.output.columns[2..]);
}

#[test]
fn opposite_hidden_keys_have_distinct_inputs_and_only_selected_outputs() {
    let source = compile(
        "SELECT a, dense_rank() OVER (ORDER BY a + 1), dense_rank() OVER (ORDER BY 0 - a)
        FROM fixture.source ORDER BY a + 1",
    );
    assert_eq!(source.plan().result_port().unwrap().fields.len(), 3);
    let keys: Vec<_> = source
        .plan()
        .fragments()
        .values()
        .flat_map(|fragment| fragment.nodes().values())
        .filter(|node| matches!(&node.kind, NodeKind::Window(_)))
        .map(|node| node.required_inputs[0].ordering[0].value)
        .collect();
    assert_eq!(keys.len(), 2);
    assert_ne!(keys[0], keys[1]);
}

#[test]
fn partitioned_join_reads_the_original_char_window_key() {
    use novarocks_physical_plan::{HashJoinCondition, JoinDistribution, expression_value};
    let source = novarocks_sql_testkit::sql_source_in(
        installed![Window, Aggregate, Value, Conversion, Text],
        "WITH l AS (SELECT c, count(*) OVER (PARTITION BY c) n
                    FROM (SELECT CAST(k AS CHAR(3)) c FROM fixture) s),
              r AS (SELECT CAST(k AS CHAR(3)) c FROM fixture)
         SELECT l.n, r.c FROM l FULL JOIN r ON l.c = r.c",
        DataType::Utf8,
    );
    let plan = source.plan();
    let (fragment, join, key) = plan
        .fragments()
        .values()
        .flat_map(|fragment| fragment.nodes().values().map(move |node| (fragment, node)))
        .find_map(|(fragment, node)| match &node.kind {
            NodeKind::HashJoin {
                distribution: JoinDistribution::Partitioned,
                condition: HashJoinCondition::Ordinary { keys, .. },
                ..
            } => Some((fragment, node, &keys[0])),
            _ => None,
        })
        .expect("full join must retain a partitioned CHAR key");
    for (root, input) in [key.left, key.right].into_iter().zip(&join.required_inputs) {
        let value = expression_value(fragment, join.id, root).expect("direct CHAR key");
        let Distribution::Hash { keys, .. } = &input.distribution else {
            panic!("expected a partitioned input");
        };
        assert_eq!(keys.as_ref(), &[value]);
    }
    assert_eq!(hash_widths(&source), [1, 1]);
}

#[test]
fn a_global_window_over_a_single_ordered_stream_keeps_the_task_domain() {
    let source = novarocks_sql_testkit::try_sql_source_with_dop_in(
        installed![Window, Aggregate, Numeric, Conversion],
        "SELECT rank() OVER (ORDER BY a)
         FROM (SELECT a FROM fixture.source ORDER BY a LIMIT 100) s",
        &[Field::new("a", DataType::Int64, true)],
        Default::default(),
        novarocks_sql_testkit::fixture_optimizer_settings(),
        4,
    )
    .unwrap();
    let fragment = source
        .plan()
        .fragments()
        .values()
        .find(|f| {
            f.nodes()
                .values()
                .any(|n| matches!(n.kind, NodeKind::Window(_)))
        })
        .unwrap();
    assert_eq!(fragment.dop_domain().select(1).unwrap(), 1);
    assert_eq!(fragment.dop_domain().select(4).unwrap(), 4);
    assert!(
        !fragment
            .nodes()
            .values()
            .any(|n| matches!(n.kind, NodeKind::LocalExchange(_) | NodeKind::Sort { .. }))
    );
}

#[test]
fn final_topn_to_window_keeps_instance_placement_and_routes_only_for_parallel_consumption() {
    for requested in [1, 4] {
        let source = novarocks_sql_testkit::try_sql_source_with_dop_in(
            installed![Window, Aggregate, Numeric, Conversion],
            "SELECT row_number() OVER (PARTITION BY a ORDER BY b)
             FROM (SELECT a,b FROM fixture.source ORDER BY a NULLS FIRST,b LIMIT 100) s",
            &["a", "b"].map(|name| Field::new(name, DataType::Int64, true)),
            Default::default(),
            novarocks_sql_testkit::fixture_optimizer_settings(),
            requested,
        )
        .unwrap();
        let (fragment, window) = source
            .plan()
            .fragments()
            .values()
            .find_map(|f| {
                f.nodes()
                    .values()
                    .find(|node| matches!(node.kind, NodeKind::Window(_)))
                    .map(|node| (f, node))
            })
            .unwrap();
        assert_eq!(fragment.dop_domain().select(requested).unwrap(), requested);
        assert_eq!(fragment.dop_domain().select(1).is_ok(), requested == 1);
        assert_eq!(fragment.dop_domain().select(4).unwrap(), requested);
        let mut at = window.inputs[0];
        let mut local = 0;
        loop {
            let input = &fragment.nodes()[&at];
            match &input.kind {
                NodeKind::Limit {
                    phase: novarocks_physical_plan::LimitPhase::OrderedFinal,
                    limit: Some(100),
                    offset: 0,
                } => {
                    let NodeKind::ExchangeSource { edge, .. } =
                        fragment.nodes()[&input.inputs[0]].kind
                    else {
                        panic!("expected the merging exchange");
                    };
                    let transfer = &source.plan().edges()[&edge];
                    assert_eq!(transfer.merge_keys.as_ref().unwrap().destination.len(), 2);
                    let sender = &source.plan().fragments()[&transfer.source.fragment];
                    let merge = &sender.nodes()[&sender.root()];
                    assert!(matches!(
                        merge.kind,
                        NodeKind::LocalExchange(
                            novarocks_physical_plan::LocalExchange::MergeLanes { .. }
                        )
                    ));
                    assert!(matches!(
                        sender.nodes()[&merge.inputs[0]].kind,
                        NodeKind::TopN {
                            phase: novarocks_physical_plan::TopNPhase::Partial,
                            limit: 100,
                            offset: 0,
                            ..
                        }
                    ));
                    break;
                }
                NodeKind::LocalExchange(novarocks_physical_plan::LocalExchange::HashToLanes(
                    keys,
                )) => {
                    assert_eq!(keys.len(), 1);
                    assert_eq!(input.output_properties.ordering.len(), 2);
                    local += 1;
                }
                NodeKind::Project { .. } => {}
                other => {
                    panic!("unexpected operation between the ordered limit and Window: {other:?}")
                }
            }
            at = input.inputs[0];
        }
        assert_eq!(local, usize::from(requested > 1));
    }
}
