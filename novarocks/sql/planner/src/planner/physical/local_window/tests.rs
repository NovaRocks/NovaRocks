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

//! Inspect the selected private actions and child order before fragment slicing.

use super::*;
use crate::catalog::{PlannerTableProvider, ResolvedAnalyzerTable};
use crate::optimizer::options::SessionOptimizerSettings;
use crate::optimizer::test_optimizer_control;
use crate::planner::table::{SqlScanKind, TableDef};
use arrow::datatypes::DataType;
use novarocks_catalog_types::schema::ColumnDef;

struct Input;
impl PlannerTableProvider for Input {
    fn resolve_table_for_analysis(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
    ) -> Result<ResolvedAnalyzerTable, String> {
        Ok(ResolvedAnalyzerTable::from_planner(
            catalog,
            database,
            TableDef {
                name: table.into(),
                columns: ["a", "b", "c"]
                    .map(|name| ColumnDef {
                        name: name.into(),
                        data_type: DataType::Int64,
                        nullable: true,
                        write_default: None,
                        logical_type: None,
                    })
                    .to_vec(),
                iceberg_row_lineage_metadata_columns: Vec::new(),
                source: crate::compiler::mv_rewrite::test_scan_source(SqlScanKind::ConnectorRead),
            },
        ))
    }
}

fn plan(sql: &str, requested: u32, pushdown: bool) -> PhysicalPlanNode {
    let control = test_optimizer_control();
    let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
    let (resolved, registry, mut factory) = crate::analyzer::analyze(
        sql_catalog![Window, Aggregate, Value, Numeric, Conversion],
        &query,
        &Input,
        "default",
    )
    .unwrap();
    let logical = crate::planner::plan_query(
        resolved,
        registry,
        &Default::default(),
        &mut factory,
        control,
    )
    .unwrap();
    let mut arena = crate::optimizer::scalar::ScalarArena::with_test_catalog(sql_catalog![
        Window, Aggregate, Value, Numeric, Conversion
    ]);
    let expr = crate::planner::optimizer_bridge::logical::try_to_optimizer_expr(
        &logical, &mut arena, control,
    )
    .unwrap();
    let mut settings = SessionOptimizerSettings::default();
    if !pushdown {
        settings
            .disabled_rules
            .push("RankingWindowPredicatePushdown".into());
    }
    let winner = crate::optimizer::optimize_with_test_table_statistics(
        expr,
        arena,
        &Default::default(),
        factory,
        vec![],
        &settings,
    )
    .unwrap();
    let mut physical =
        crate::planner::optimizer_bridge::to_physical_plan(&winner, control).unwrap();
    plan_local_windows(
        &mut physical,
        requested,
        PipelineDopDomain {
            min: 1,
            max: 4,
            requires_power_of_two: false,
        },
        control,
    )
    .unwrap();
    physical
}

fn nodes(plan: &PhysicalPlanNode) -> Vec<&PhysicalPlanNode> {
    let mut out: Vec<_> = plan.children.iter().flat_map(nodes).collect();
    out.push(plan);
    out
}

fn windows(plan: &PhysicalPlanNode) -> Vec<&LocalWindowPlan> {
    nodes(plan)
        .into_iter()
        .filter_map(|node| match &node.kind {
            Kind::Window(window) => Some(window.local.as_deref().unwrap()),
            _ => None,
        })
        .collect()
}

fn ids(order: &[SortItem]) -> Vec<ColumnId> {
    order.iter().map(|key| column(&key.expr).unwrap()).collect()
}

#[test]
fn row_bounds_without_width_only_price_sort_cpu_and_local_network() {
    let mut input = plan("SELECT a FROM t", 4, true).stats;
    input.rows_known = true;
    input.output_row_count = 8.0;
    input.output_size_bytes = None;
    let gather = local_exchange_cost(&input, &LocalExchange::Gather);
    assert!(!gather.known.cpu && !gather.known.memory && gather.known.network);
    let sort = local_sort_cost(&input, &[]);
    assert!(sort.known.cpu && !sort.known.memory && sort.known.network);
    assert_eq!(sort.cpu_cost, 24.0);

    input.output_size_bytes = Some(72.0);
    let gather = local_exchange_cost(&input, &LocalExchange::Gather);
    assert_eq!(gather.known, KnownCosts::ALL);
    assert_eq!(gather.cpu_cost, 72.0);
    assert_eq!(local_sort_cost(&input, &[]).memory_cost, 72.0);
}

#[test]
fn ordered_final_topn_is_single_and_stable_routing_keeps_its_order() {
    for requested in [1, 4] {
        let tree = plan(
            "SELECT row_number() OVER (PARTITION BY a ORDER BY b)
            FROM (SELECT a,b FROM t ORDER BY a DESC NULLS LAST,b LIMIT 100) s",
            requested,
            true,
        );
        let action = windows(&tree)[0];
        assert_eq!(action.known_prefix, 2);
        assert!(action.sort.is_none());
        assert!(action.row_number.is_none());
        assert!(!action.ordering[0].asc);
        assert!(!action.ordering[0].nulls_first);
        if requested == 1 {
            assert_eq!(action.width, PipelineWidth::One);
            assert!(action.exchange.is_none());
            assert!(action.hash_keys.is_empty());
        } else {
            assert_eq!(action.width, PipelineWidth::Many);
            assert_eq!(
                action.exchange,
                Some(LocalExchange::HashToLanes(action.effective_keys.clone()))
            );
            assert_eq!(action.exchange_cost.as_ref().unwrap().network_cost, 0.);
        }
        let ordered = nodes(&tree);
        let top = ordered
            .iter()
            .rposition(|node| matches!(&node.kind, Kind::TopN(_)))
            .unwrap();
        let window = ordered
            .iter()
            .position(|node| matches!(&node.kind, Kind::Window(_)))
            .unwrap();
        assert!(
            ordered[top + 1..window]
                .iter()
                .all(|node| !matches!(node.kind, Kind::Redistribute(_) | Kind::Sort(_)))
        );
    }
}

#[test]
fn common_nonleading_key_creates_a_prefix_for_the_second_group() {
    let tree = plan(
        "SELECT sum(b) OVER (PARTITION BY a,c), sum(a) OVER (PARTITION BY b,c)
        FROM (SELECT a,b,c FROM t LIMIT 100) s",
        4,
        true,
    );
    let [first, second] = windows(&tree)[..] else {
        panic!("two groups")
    };
    let [a, c] = first.effective_keys[..] else {
        panic!("a,c")
    };
    let [b, c2] = second.effective_keys[..] else {
        panic!("b,c")
    };
    assert_eq!(c, c2);
    assert_eq!(first.exchange, Some(LocalExchange::HashToLanes(vec![c])));
    assert_eq!(ids(&first.ordering), [c, a]);
    assert_eq!(first.sort.as_ref().unwrap().known_prefix, 0);
    assert_eq!(second.hash_keys, [c]);
    assert!(second.exchange.is_none());
    assert!(second.exchange_cost.is_none());
    assert_eq!(ids(&second.ordering), [c, b]);
    assert_eq!(second.sort.as_ref().unwrap().known_prefix, 1);
    assert_eq!(second.sort.as_ref().unwrap().cost.network_cost, 0.);
}

#[test]
fn short_peers_keep_their_own_key_when_one_longer_order_serves_both() {
    let tree = plan(
        "SELECT rank() OVER (PARTITION BY a ORDER BY b),
        row_number() OVER (PARTITION BY a ORDER BY b,c) FROM t ORDER BY a,b,c",
        4,
        true,
    );
    let [short, long] = windows(&tree)[..] else {
        panic!("two groups")
    };
    assert_eq!(short.sort.as_ref().unwrap().sort.items.len(), 3);
    assert!(long.exchange.is_none() && long.sort.is_none());
    assert_eq!(long.known_prefix, 3);
    let peer_keys: Vec<_> = nodes(&tree)
        .into_iter()
        .filter_map(|node| match &node.kind {
            Kind::Window(w) => Some(w.window_exprs[0].order_by.len()),
            _ => None,
        })
        .collect();
    assert_eq!(peer_keys, [1, 2]);
    assert_eq!(
        nodes(&tree)
            .iter()
            .filter(|node| matches!(node.kind, Kind::Sort(_)))
            .count(),
        1
    );
}

#[test]
fn counter_is_independent_of_filter_and_only_adjacent_safe_aliases_bound_it() {
    let base = "SELECT row_number() OVER (PARTITION BY a) AS rn FROM t";
    for (sql, enabled, limit) in [
        (base.to_string(), true, None),
        (
            format!("SELECT rn FROM ({base}) s WHERE rn = 3 LIMIT 1"),
            true,
            Some(3),
        ),
        (
            format!("SELECT rn FROM ({base}) s WHERE rn <= 3"),
            false,
            None,
        ),
        (
            format!("SELECT rn FROM ({base}) s WHERE rn > 2"),
            true,
            None,
        ),
        (
            format!("SELECT rn FROM ({base}) s WHERE rn IN (1,4) AND rn < 4"),
            true,
            Some(3),
        ),
        (
            format!("SELECT rn FROM ({base}) s WHERE rn BETWEEN 2 AND 6"),
            true,
            Some(6),
        ),
    ] {
        let tree = plan(&sql, 4, enabled);
        let action = windows(&tree)[0];
        assert!(action.sort.is_none() && action.ordering.is_empty(), "{sql}");
        assert_eq!(
            action.row_number.unwrap().limit.map(NonZeroU64::get),
            limit,
            "{sql}"
        );
        if sql.contains("WHERE") {
            assert!(
                nodes(&tree)
                    .iter()
                    .any(|node| matches!(node.kind, Kind::Filter(_)))
            );
        }
    }
}

#[test]
fn demand_is_resolved_before_counter_selection_and_a_second_window_blocks_the_bound() {
    let base = "SELECT a, row_number() OVER (PARTITION BY a) AS rn, count(*) OVER (PARTITION BY a) AS n FROM t";
    let pruned = plan(&format!("SELECT rn FROM ({base}) s WHERE rn <= 2"), 4, true);
    assert_eq!(
        windows(&pruned)[0].row_number.unwrap().limit,
        NonZeroU64::new(2)
    );
    let mixed = plan(base, 4, true);
    assert!(windows(&mixed)[0].row_number.is_none());
    let layered = plan(
        "SELECT n FROM (
        SELECT rn, count(*) OVER (PARTITION BY a) AS n FROM (
          SELECT a,row_number() OVER (PARTITION BY a) AS rn FROM t
        ) s) q WHERE rn = 1",
        4,
        true,
    );
    let [counter, count] = windows(&layered)[..] else {
        panic!("two groups")
    };
    assert_eq!(counter.row_number.unwrap().limit, None);
    assert!(count.row_number.is_none());
    assert!(
        nodes(&layered)
            .iter()
            .any(|node| matches!(node.kind, Kind::Filter(_)))
    );
}

#[test]
fn ordered_rank_bound_keeps_its_exact_blocking_sort_even_after_topn() {
    let tree = plan(
        "SELECT r FROM (
        SELECT rank() OVER (PARTITION BY a ORDER BY b) AS r
        FROM (SELECT a,b FROM t ORDER BY a NULLS FIRST,b LIMIT 100) s
        ) w WHERE r <= 3",
        4,
        true,
    );
    let group = windows(&tree)[0];
    let sort = group.sort.as_ref().unwrap();
    assert_eq!(sort.known_prefix, 0);
    assert_eq!(sort.sort.partition_limit, Some(3));
    assert_eq!(sort.sort.topn_type, Some(crate::common::SqlTopNType::Rank));
    assert_eq!(sort.sort.items.len(), 2);
}

#[test]
fn constant_partitions_read_one_stream_and_repeated_keys_are_not_removed_from_order() {
    let constant = plan(
        "SELECT row_number() OVER (PARTITION BY 1, NULL) FROM t",
        4,
        true,
    );
    let group = windows(&constant)[0];
    assert!(group.effective_keys.is_empty());
    assert!(group.row_number.is_none());
    // The input already arrives as one ordered stream.
    assert!(group.exchange.is_none() && group.sort.is_none());
    assert_eq!(group.ordering.len(), 2);
    let repeated = plan("SELECT sum(b) OVER (PARTITION BY a,a,NULL) FROM t", 4, true);
    let group = windows(&repeated)[0];
    assert_eq!(group.effective_keys.len(), 1);
    assert_eq!(group.ordering.len(), 3);
    assert_eq!(ids(&group.ordering)[0], ids(&group.ordering)[1]);
}

#[test]
fn unpartitioned_order_uses_an_existing_single_stream_prefix() {
    let tree = plan(
        "SELECT row_number() OVER (ORDER BY a,b)
        FROM (SELECT a,b FROM t ORDER BY a LIMIT 100) s",
        4,
        true,
    );
    let action = windows(&tree)[0];
    assert!(action.hash_keys.is_empty());
    assert!(action.exchange.is_none() && action.sort.is_none());
    // The order arrives from below, where one sort completes the known prefix.
    let sorts = nodes(&tree)
        .into_iter()
        .filter_map(|node| match &node.kind {
            Kind::Sort(sort) => Some(sort.items.len()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(sorts, [2]);
}

#[test]
fn unsafe_filter_or_computed_intermediate_projection_cannot_bound_the_counter() {
    for sql in [
        "SELECT rn FROM (SELECT a, row_number() OVER (PARTITION BY b) rn FROM t) s
            WHERE rn <= 2 AND 6 / a > 0",
        "SELECT rn, x FROM (SELECT 6 / a x, row_number() OVER (PARTITION BY b) rn FROM t) s
            WHERE rn <= 2",
        "SELECT rn FROM (SELECT row_number() OVER (PARTITION BY b) rn FROM t) s
            WHERE rn <= 2 AND random() < 0.5",
    ] {
        let tree = plan(sql, 4, true);
        let action = windows(&tree)[0];
        assert_eq!(action.row_number.unwrap().limit, None, "{sql}");
    }
}

#[test]
fn changing_lanes_between_counter_and_rank_only_loses_order_when_streams_mix() {
    for requested in [1, 4] {
        let tree = plan(
            "SELECT rn, rank() OVER (PARTITION BY b ORDER BY a) FROM (
              SELECT a,b,row_number() OVER (PARTITION BY a) rn
              FROM (SELECT a,b FROM t ORDER BY b,a LIMIT 100) ordered_rows
            ) numbered",
            requested,
            true,
        );
        let [counter, rank] = windows(&tree)[..] else {
            panic!("two groups")
        };
        assert!(counter.row_number.is_some());
        assert_eq!(counter.ordering.len(), 2);
        assert!(counter.sort.is_none());
        if requested == 1 {
            assert!(counter.exchange.is_none() && rank.exchange.is_none());
            assert!(rank.sort.is_none());
            assert_eq!(rank.known_prefix, 2);
        } else {
            assert!(counter.exchange.is_some() && rank.exchange.is_some());
            assert_ne!(counter.hash_keys, rank.hash_keys);
            assert_eq!(rank.sort.as_ref().unwrap().known_prefix, 0);
        }
    }
}

#[test]
fn partition_accepts_a_permutation_but_null_order_in_the_peer_suffix_must_match() {
    let tree = plan(
        "SELECT rank() OVER (PARTITION BY a,b ORDER BY c NULLS LAST)
         FROM (SELECT a,b,c FROM t ORDER BY b DESC,a,c NULLS FIRST LIMIT 100) s",
        4,
        true,
    );
    let group = windows(&tree)[0];
    let [a, b] = group.effective_keys[..] else {
        panic!("two keys")
    };
    let sort = group.sort.as_ref().unwrap();
    assert_eq!(sort.known_prefix, 2);
    assert_eq!(ids(&group.ordering)[..2], [b, a]);
    assert!(!group.ordering[0].asc);
    assert!(!group.ordering[2].nulls_first);
}

#[test]
fn remote_edge_cuts_both_lane_reuse_and_order_reuse() {
    let tree = plan(
        "SELECT sum(b) OVER (PARTITION BY a,c), sum(a) OVER (PARTITION BY b,c) FROM t",
        4,
        true,
    );
    let [first, second] = windows(&tree)[..] else {
        panic!("two groups")
    };
    assert_eq!(first.hash_keys, first.effective_keys);
    assert_eq!(second.hash_keys, second.effective_keys);
    assert!(second.exchange.is_some());
    assert_eq!(second.sort.as_ref().unwrap().known_prefix, 0);
    assert!(nodes(&tree).iter().any(|node| matches!(&node.kind,
        Kind::Redistribute(exchange) if matches!(exchange.mode, super::super::RedistributeMode::Hash { .. }))
        && matches!(&node.children[0].kind, Kind::Window(_))));
}

#[test]
fn a_coarser_hash_is_reused_but_a_finer_hash_requires_a_new_exchange() {
    let (a, b) = (ColumnId(1), ColumnId(2));
    let mut streams = Streams {
        hash: vec![a],
        ..Default::default()
    };
    assert_eq!(streams.colocate(PipelineWidth::Many, &[b, a], &[]), None);
    assert_eq!(streams.hash, [a]);
    streams.hash = vec![a, b];
    assert_eq!(
        streams.colocate(PipelineWidth::Many, &[a], &[]),
        Some(LocalExchange::HashToLanes(vec![a]))
    );
    assert_eq!(streams.hash, [a]);
    assert_eq!(
        streams.colocate(PipelineWidth::One, &[a], &[]),
        Some(LocalExchange::Gather)
    );
    assert!(streams.single && streams.hash.is_empty());
}

#[test]
fn projection_truncates_order_independently_from_complete_hash_mapping() {
    let tree = plan(
        "SELECT rank() OVER (PARTITION BY a,b ORDER BY c) FROM t",
        4,
        true,
    );
    let action = windows(&tree)[0];
    let alias = ColumnId(1000);
    let expr = &action.ordering[0].expr;
    let project = PlanProjectNode {
        items: vec![crate::analysis::ProjectItem {
            expr: expr.clone(),
            output_column_id: alias,
            output_name: "k".into(),
        }],
        output_qualifier: None,
    };
    let outputs = [OutputColumn {
        column_id: alias,
        name: "k".into(),
        value_type: expr.value_type.clone(),
        is_internal: false,
    }];
    let [a, b] = action.hash_keys[..] else {
        panic!("two keys")
    };
    for (hash, expected) in [(vec![a, b], vec![]), (vec![a], vec![alias])] {
        let mut streams = Streams {
            hash,
            ordering: action.ordering.clone(),
            ..Default::default()
        };
        streams.remap(&outputs, Some(&project));
        assert_eq!(streams.hash, expected);
        assert_eq!(ids(&streams.ordering), [alias]);
    }
}
