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

use super::super::*;
use crate::analysis::{ExprKind, JoinKind, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::memo::MExpr;
use crate::optimizer::statistics::TableStatistics;
use crate::planner::optimizer_bridge::scalar::intern_typed;
use crate::planner::optimizer_bridge::scalar::intern_window_exprs;
use arrow::datatypes::DataType;

fn col(id: u32) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId(id),
            qualifier: None,
            column: format!("c{id}"),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    }
}

fn eq_cond(memo: &mut Memo, left: TypedExpr, right: TypedExpr) -> PhysicalHashJoinEqCondition {
    PhysicalHashJoinEqCondition {
        facts: crate::optimizer::operator::HashJoinKeyFacts::new(true),
        left: intern_typed(
            &mut memo.scalars,
            &left,
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap(),
        right: intern_typed(
            &mut memo.scalars,
            &right,
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap(),
        null_safe: false,
        match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
    }
}

fn scan_op(table: &str) -> Operator {
    Operator::PhysicalScan(ScanOp {
        database: "db".into(),
        table: crate::planner::table::TableDef {
            name: table.into(),
            columns: vec![],
            iceberg_row_lineage_metadata_columns: vec![],
            source: crate::compiler::mv_rewrite::test_scan_source(
                crate::planner::table::SqlScanKind::ConnectorRead,
            ),
        },
        alias: None,
        stats_ref: None,
        columns: vec![],
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    })
}

fn table_stats_for_cascaded() -> HashMap<String, TableStatistics> {
    let mut ts = HashMap::new();
    ts.insert(
        "a".to_string(),
        TableStatistics {
            row_count: 10_000,
            column_stats: HashMap::new(),
        },
    );
    ts.insert(
        "b".to_string(),
        TableStatistics {
            row_count: 10_000,
            column_stats: HashMap::new(),
        },
    );
    // Small enough for the default broadcast feasibility budgets.
    ts.insert(
        "small".to_string(),
        TableStatistics {
            row_count: 100,
            column_stats: HashMap::new(),
        },
    );
    ts
}

/// Build: Window[part=c10] -> BroadcastJoin(inner) -> (ShuffleJoin(a.c10 = b.c20), small)
/// Returns (memo, root_group_id, broadcast_join_group_id).
fn memo_window_over_broadcast_join(keys: &[u32]) -> (Memo, GroupId, GroupId) {
    let mut memo = Memo::new();

    let g_a = memo.new_group(MExpr {
        id: 0,
        op: scan_op("a"),
        children: vec![],
    });
    let g_b = memo.new_group(MExpr {
        id: 1,
        op: scan_op("b"),
        children: vec![],
    });
    let g_small = memo.new_group(MExpr {
        id: 2,
        op: scan_op("small"),
        children: vec![],
    });

    super::set_group_logical_stats_for_test(
        &mut memo,
        g_small,
        1.,
        9.,
        crate::optimizer::statistics::Confidence::Exact,
    );
    let shuffle_join = Operator::PhysicalHashJoin(PhysicalHashJoinOp {
        join_type: JoinKind::Inner,
        build_side: crate::optimizer::operator::HashJoinBuildSide::Right,
        distribution: JoinDistribution::Shuffle,
        condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
            keys: vec![eq_cond(&mut memo, col(10), col(20))],
            residual: None,
        },
    });
    let g_sj = memo.new_group(MExpr {
        id: 3,
        op: shuffle_join,
        children: vec![g_a, g_b],
    });

    let broadcast_join = Operator::PhysicalHashJoin(PhysicalHashJoinOp {
        join_type: JoinKind::Inner,
        build_side: crate::optimizer::operator::HashJoinBuildSide::Right,
        distribution: JoinDistribution::Broadcast,
        condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
            keys: vec![eq_cond(&mut memo, col(11), col(40))],
            residual: None,
        },
    });
    let g_bj = memo.new_group(MExpr {
        id: 4,
        op: broadcast_join,
        children: vec![g_sj, g_small],
    });

    for (group, ids) in [(g_sj, &[10, 11, 20][..]), (g_bj, &[10, 11, 20, 40][..])] {
        let mut props = crate::optimizer::memo::LogicalProperties::new(
            ids.iter().copied().map(super::key_column).collect(),
            1_000_000.,
        );
        props.row_count_confidence = crate::optimizer::statistics::Confidence::Exact;
        memo.groups[group].logical_props = Some(props);
    }
    let window_expr = crate::planner::payload::WindowExpr {
        name: "max".into(),
        args: vec![col(10)],
        binding: crate::functions::test_resolved_aggregate("max", &[DataType::Int64], false),
        function_order_by: vec![],
        aggregate_binding: None,
        partition_by: keys.iter().copied().map(col).collect(),
        order_by: vec![],
        window_frame: None,
        ignore_nulls: false,
        distinct: false,
        output_name: "win".into(),
        output_column_id: ColumnId(1000),
        result_type: DataType::Int64,
    };
    let window = Operator::PhysicalWindow(WindowOp {
        owns_sort: false,
        window_exprs: intern_window_exprs(
            &mut memo.scalars,
            &[window_expr],
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap(),
        output_columns: vec![crate::analysis::OutputColumn {
            column_id: ColumnId(1000),
            name: "win".into(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

            is_internal: false,
        }],
    });
    let g_w = memo.new_group(MExpr {
        id: 5,
        op: window,
        children: vec![g_bj],
    });

    (memo, g_w, g_bj)
}

#[test]
fn winner_records_actual_output_for_scan() {
    let (memo, gid) = super::single_scan_memo();
    let mut ctx = SearchContext::new_for_test(super::legacy_stats_input(super::make_table_stats()));
    ctx.optimize_group(&memo, gid, &PhysicalPropertySet::any())
        .unwrap();
    let w = ctx.winners.get(&(gid, PhysicalPropertySet::any())).unwrap();
    assert_eq!(w.output, PhysicalPropertySet::any());
}

#[test]
fn window_keeps_the_probe_partition_when_only_sorting_is_needed() {
    for (keys, needs_exchange) in [(&[10][..], false), (&[10, 11], false), (&[11], true)] {
        let (memo, root, broadcast) = memo_window_over_broadcast_join(keys);
        let mut ctx =
            SearchContext::new_for_test(super::legacy_stats_input(table_stats_for_cascaded()));
        let required = super::hash_request(&[10, 11], HashSource::ShuffleJoin);
        assert!(
            ctx.optimize_group(&memo, root, &required)
                .unwrap()
                .is_finite()
        );
        let window = &ctx.winners[&(root, required)];
        let child = &ctx.winners[&(broadcast, window.child_props[0].clone())];
        assert_eq!(
            child.child_props,
            [PhysicalPropertySet::any(), PhysicalPropertySet::broadcast()]
        );
        let expected = if needs_exchange { 11 } else { 10 };
        assert_eq!(
            child.output.distribution.hash_cols(),
            Some(&[ColumnId(expected)][..])
        );
        assert_eq!(child.enforcers.len(), if needs_exchange { 2 } else { 1 });
        assert_eq!(child.output.ordering, window.child_props[0].ordering);
        let sort = child.enforcers.last().unwrap();
        assert!(matches!(sort.kind, EnforcerKind::Sort(_)));
        assert_eq!(sort.child_props.distribution, child.output.distribution);
        let total = child
            .enforcers
            .iter()
            .fold(child.operator_cumulative_cost.clone(), |cost, step| {
                cost.add_sanitized(&step.cost_estimate)
            });
        super::assert_cost_estimate_close(&total, &child.cost_estimate);
        if needs_exchange {
            assert!(matches!(
                &child.enforcers.first().unwrap().kind,
                EnforcerKind::Distribution(_)
            ));
        } else {
            assert!(matches!(
                &child.enforcers.first().unwrap().kind,
                EnforcerKind::Sort(_)
            ));
            assert_eq!(child.output.ordering, window.child_props[0].ordering);
        }
        let enforcer = window.enforcers.first().unwrap();
        assert!(matches!(enforcer.kind, EnforcerKind::Distribution(_)));
        assert_eq!(enforcer.child_props, child.output);
    }
}

#[test]
fn broadcast_preserves_the_equivalent_probe_key_and_only_three_shuffles_are_charged() {
    use crate::optimizer::statistics::Confidence;
    let (mut memo, _, abd) = memo_window_over_broadcast_join(&[10]);
    let c = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: scan_op("c"),
        children: vec![],
    });
    let key = eq_cond(&mut memo, col(20), col(30));
    let root = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalHashJoin(PhysicalHashJoinOp {
            join_type: JoinKind::Inner,
            build_side: HashJoinBuildSide::Right,
            distribution: JoinDistribution::Unknown,
            condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
                keys: vec![key],
                residual: None,
            },
        }),
        children: vec![abd, c],
    });
    let ab = memo.groups[abd].physical_exprs[0].children[0];
    let d = memo.groups[abd].physical_exprs[0].children[1];
    let a = memo.groups[ab].physical_exprs[0].children[0];
    let b = memo.groups[ab].physical_exprs[0].children[1];
    for group in [ab, abd] {
        let Operator::PhysicalHashJoin(join) = &mut memo.groups[group].physical_exprs[0].op else {
            unreachable!()
        };
        join.distribution = JoinDistribution::Unknown;
    }
    for id in [a, b, c, d, root] {
        super::set_group_logical_stats_for_test(
            &mut memo,
            id,
            if id == d { 1. } else { 1_000_000. },
            8.,
            Confidence::Exact,
        );
    }
    let props = memo.groups[abd].logical_props.as_mut().unwrap();
    props
        .equivalence_classes
        .merge_pair(ColumnId(10), ColumnId(20));
    let options = CostOptions {
        join_max_broadcast_table_size_bytes: 16384,
        ..Default::default()
    };
    let mut ctx = SearchContext::new_with_options_for_test(super::empty_stats_input(), options);
    let any = PhysicalPropertySet::any();
    ctx.optimize_group(&memo, root, &any).unwrap();
    let mut pending = vec![(root, any)];
    let mut hash = vec![];
    let mut broadcast = vec![];
    while let Some(pair) = pending.pop() {
        let winner = &ctx.winners[&pair];
        for cost in winner.enforcers.iter().map(|step| &step.cost_estimate) {
            assert!(cost.network_cost > 0.);
            if winner.output == PhysicalPropertySet::broadcast() {
                broadcast.push(pair.0);
            } else {
                assert!(winner.output.distribution.hash_cols().is_some());
                hash.push(pair.0);
            }
        }
        pending.extend(
            memo.groups[pair.0].physical_exprs[winner.expr_index]
                .children
                .iter()
                .copied()
                .zip(winner.child_props.iter().cloned()),
        );
    }
    hash.sort_unstable();
    assert_eq!(hash, [a, b, c]);
    assert_eq!(broadcast, [d]);
}
