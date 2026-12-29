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
use crate::analysis::{ExprKind, TypedExpr};
use crate::column_id::ColumnId;
use crate::planner::optimizer_bridge::scalar::intern_typed;
use arrow::datatypes::DataType;

fn intern_col_ref(scalars: &mut ScalarArena, col_id: u32, name: &str) -> ScalarId {
    let expr = TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId::new_for_test(col_id),
            qualifier: None,
            column: name.to_string(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
    };
    intern_typed(scalars, &expr, crate::optimizer::test_optimizer_control()).unwrap()
}

fn col_stat_with_ndv(ndv: f64) -> ColumnStatistic {
    ColumnStatistic {
        min_value: 0.0,
        max_value: ndv,
        nulls_fraction: 0.0,
        width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
        ..ColumnStatistic::for_test_with_ndv(ndv, Confidence::Exact)
    }
}

/// NDV=10 partition key, k=3 → output capped at 10*3=30 (< child_rows=1000).
#[test]
fn sort_partition_limit_caps_output_rows() {
    let partition_col_id = 42u32;
    let mut scalars = ScalarArena::new();
    let partition_expr = intern_col_ref(&mut scalars, partition_col_id, "pk");
    let mut col_stats = HashMap::new();
    col_stats.insert(
        ColumnId::new_for_test(partition_col_id),
        col_stat_with_ndv(10.0),
    );

    let result =
        sort_partition_limit_output_rows_scalar(&scalars, 1000.0, &[partition_expr], &col_stats, 3);
    // ndv=10 * k=3 = 30, which is less than child_rows=1000.
    assert!(
        (result - 30.0).abs() < 1e-9,
        "expected 30.0 rows, got {result}"
    );
}

/// No partition_limit (None) → pass-through: child_rows unchanged.
#[test]
fn sort_without_partition_limit_is_passthrough() {
    // When partition_limit is None the operator arm returns child_stats directly.
    // We test this indirectly by verifying the helper is NOT called (i.e., it's
    // only invoked inside the Some(k) branch). Here we simply confirm that with
    // an empty partition_exprs and any k, we get child_rows back (the no-partition
    // fallback path inside the helper itself).
    let scalars = ScalarArena::new();
    let result =
        sort_partition_limit_output_rows_scalar(&scalars, 5000.0, &[], &HashMap::new(), 99);
    assert!(
        (result - 5000.0).abs() < 1e-9,
        "expected passthrough 5000.0, got {result}"
    );
}

/// cap never exceeds child_rows even when ndv*k > child_rows.
#[test]
fn sort_partition_limit_never_inflates_above_child_rows() {
    let partition_col_id = 43u32;
    let mut scalars = ScalarArena::new();
    let partition_expr = intern_col_ref(&mut scalars, partition_col_id, "pk2");
    let mut col_stats = HashMap::new();
    col_stats.insert(
        ColumnId::new_for_test(partition_col_id),
        col_stat_with_ndv(500.0),
    );

    // ndv=500 * k=10 = 5000, but child_rows=200 → must be capped at 200.
    let result =
        sort_partition_limit_output_rows_scalar(&scalars, 200.0, &[partition_expr], &col_stats, 10);
    assert!(
        (result - 200.0).abs() < 1e-9,
        "expected cap at child_rows=200.0, got {result}"
    );
}

/// When no column stats are present, get_expr_ndv returns DEFAULT_EXPR_NDV=10.
/// The output is still bounded by child_rows.
#[test]
fn sort_partition_limit_fallback_default_ndv_when_no_stats() {
    let mut scalars = ScalarArena::new();
    let partition_expr = intern_col_ref(&mut scalars, 99, "unknown_col");
    // No stats → get_expr_ndv returns 10.0 (DEFAULT_EXPR_NDV).
    // ndv=10 * k=5 = 50, child_rows=1000 → 50.
    let result = sort_partition_limit_output_rows_scalar(
        &scalars,
        1000.0,
        &[partition_expr],
        &HashMap::new(),
        5,
    );
    assert!(
        (result - 50.0).abs() < 1e-9,
        "expected 50.0 with default NDV, got {result}"
    );
}

#[test]
fn window_and_local_estimates_keep_evidence_separate() {
    use crate::optimizer::operator::{TopNOp, TopNPhase};
    use crate::optimizer::statistics::{GroundedRows, Statistics};
    let arena = ScalarArena::new();
    let input = Statistics {
        output_row_count: 100.,
        grounded_rows: GroundedRows::known(100.),
        ..Default::default()
    };
    let mut topn = TopNOp {
        with_ties: false,
        items: vec![],
        limit: Some(7),
        offset: Some(97),
        phase: TopNPhase::Final,
        is_split: false,
    };
    for (offset, expected) in [(97, 3.), (105, 0.), (0, 7.)] {
        topn.offset = Some(offset);
        let plain = super::super::window_statistics(input.clone(), topn.limit, topn.offset);
        let final_stats = super::super::topn_statistics(&arena, input.clone(), &topn, Some(3.));
        assert_eq!(plain.output_row_count, expected);
        assert_eq!(final_stats.output_row_count, expected);
    }
    for phase in [
        TopNPhase::Partial,
        TopNPhase::Local {
            required: Default::default(),
        },
    ] {
        topn.phase = phase;
        let partial = super::super::topn_statistics(&arena, input.clone(), &topn, Some(3.));
        assert_eq!(partial.output_row_count, 21.);
        assert_eq!(partial.grounded_rows, input.grounded_rows);
        let unknown = super::super::topn_statistics(&arena, input.clone(), &topn, None);
        assert_eq!(unknown.output_row_count, 100.);
        let missing = Statistics {
            grounded_rows: GroundedRows::MissingBase,
            ..input.clone()
        };
        let fallback = super::super::topn_statistics(&arena, missing, &topn, Some(3.));
        assert_eq!(fallback.grounded_rows, GroundedRows::MissingBase);
        assert_eq!(fallback.output_row_count, 100.);
    }
}

#[test]
fn initial_limit_and_split_final_use_the_original_cardinality() {
    use crate::optimizer::memo::LogicalProperties;
    use crate::optimizer::operator::{LimitOp, SortOp, TopNOp, TopNPhase, ValuesOp};
    for (rows, offset, limit, expected) in [
        (1., 2, 2, 0.),
        (100., 90, 20, 10.),
        (30., 2, 2, 2.),
        (30., 2, 0, 0.),
    ] {
        let mut memo = Memo::new();
        memo.topn_workers = Some(3.);
        let source = memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalValues(ValuesOp {
                rows: vec![],
                columns: vec![],
            }),
            children: vec![],
        });
        memo.groups[source].logical_props = Some(LogicalProperties::new(vec![], rows));
        let sort = memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalSort(SortOp {
                items: vec![],
                analytic_partition_exprs: vec![],
                partition_limit: None,
                topn_type: None,
            }),
            children: vec![source],
        });
        let original = memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalLimit(LimitOp {
                with_ties: false,
                requires_order: true,
                limit: Some(limit),
                offset: Some(offset),
            }),
            children: vec![sort],
        });
        let input = OptimizerStatsInput::from_query_stats(
            &crate::optimizer::stats_input::QueryStatsSnapshot::empty(),
        );
        let control = crate::optimizer::test_optimizer_control();
        derive_group_statistics(&mut memo, &input, control).unwrap();
        assert_eq!(
            memo.groups[original]
                .logical_props
                .as_ref()
                .unwrap()
                .row_count,
            expected
        );
        if limit == 0 {
            continue;
        }
        let partial = memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalTopN(TopNOp {
                with_ties: false,
                items: vec![],
                limit: Some(offset + limit),
                offset: Some(0),
                phase: TopNPhase::Partial,
                is_split: false,
            }),
            children: vec![source],
        });
        let final_group = memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalTopN(TopNOp {
                with_ties: false,
                items: vec![],
                limit: Some(limit),
                offset: Some(offset),
                phase: TopNPhase::Final,
                is_split: true,
            }),
            children: vec![partial],
        });
        derive_group_statistics(&mut memo, &input, control).unwrap();
        assert_eq!(
            memo.groups[partial]
                .logical_props
                .as_ref()
                .unwrap()
                .row_count,
            rows.min(3. * (offset + limit) as f64)
        );
        assert_eq!(
            memo.groups[final_group]
                .logical_props
                .as_ref()
                .unwrap()
                .row_count,
            expected
        );
    }
}
