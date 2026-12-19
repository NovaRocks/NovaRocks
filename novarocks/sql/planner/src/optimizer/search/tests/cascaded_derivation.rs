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

/// Build: Window[part=c10] -> BroadcastJoin(inner) -> (ShuffleJoin(a.c10 = b.c10), small)
/// Returns (memo, root_group_id, broadcast_join_group_id).
fn memo_window_over_broadcast_join() -> (Memo, GroupId, GroupId) {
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

    let shuffle_join = Operator::PhysicalHashJoin(PhysicalHashJoinOp {
        join_type: JoinKind::Inner,
        build_side: crate::optimizer::operator::HashJoinBuildSide::Right,
        distribution: JoinDistribution::Shuffle,
        condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
            keys: vec![eq_cond(&mut memo, col(10), col(10))],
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
            keys: vec![eq_cond(&mut memo, col(10), col(10))],
            residual: None,
        },
    });
    let g_bj = memo.new_group(MExpr {
        id: 4,
        op: broadcast_join,
        children: vec![g_sj, g_small],
    });

    let window_expr = crate::planner::payload::WindowExpr {
        name: "max".into(),
        args: vec![col(10)],
        binding: crate::functions::test_resolved_aggregate("max", &[DataType::Int64], false),
        function_order_by: vec![],
        aggregate_binding: None,
        partition_by: vec![col(10)],
        order_by: vec![],
        window_frame: None,
        ignore_nulls: false,
        distinct: false,
        output_name: "win".into(),
        output_column_id: ColumnId(1000),
        result_type: DataType::Int64,
    };
    let window = Operator::PhysicalWindow(WindowOp {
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
fn cascaded_output_through_broadcast_join_repartitions_after_join() {
    let (memo, root, g_bj) = memo_window_over_broadcast_join();
    let mut ctx =
        SearchContext::new_for_test(super::legacy_stats_input(table_stats_for_cascaded()));
    let cost = ctx
        .optimize_group(&memo, root, &PhysicalPropertySet::any())
        .unwrap();
    assert!(cost.is_finite(), "search must produce a feasible plan");

    // Window group's direct winner still has no top enforcer; the child
    // winner below is responsible for satisfying the partition requirement.
    let w = ctx
        .winners
        .get(&(root, PhysicalPropertySet::any()))
        .unwrap();
    assert!(
        w.enforcer.is_none(),
        "Window should receive an already-partitioned child. winner = {w:?}"
    );

    // Broadcast joins do not advertise inherited left distribution. When
    // a parent requires hash partitioning, the enforcer must sit above the
    // entire broadcast join, not below it on only the probe child.
    let window_expr = memo.groups[root]
        .physical_exprs
        .first()
        .expect("window physical expr");
    assert_eq!(window_expr.children.as_slice(), &[g_bj]);
    let bj_req = crate::optimizer::derive::derive_required(
        &window_expr.op,
        &memo.scalars,
        &PhysicalPropertySet::any(),
        1,
    )
    .into_iter()
    .next()
    .expect("window child requirement");
    let bj_winner = ctx
        .winners
        .get(&(g_bj, bj_req))
        .expect("broadcast join child requirement should have a winner");
    assert!(
        matches!(
            bj_winner.enforcer.as_ref().map(|e| &e.kind),
            Some(EnforcerKind::Distribution(_))
        ),
        "Broadcast Join should repartition above the join. winner = {bj_winner:?}"
    );
}
