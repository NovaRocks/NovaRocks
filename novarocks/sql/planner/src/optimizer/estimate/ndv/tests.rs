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

//! Check how the estimator treats missing distinct counts.

use super::*;

use arrow::datatypes::DataType;

use crate::analysis::{ExprKind, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::estimate::arith::MAX_ROW_COUNT;
use crate::optimizer::statistics::ColumnStatistic;
use crate::planner::optimizer_bridge::scalar::intern_typed;

fn test_col_id(name: &str) -> ColumnId {
    match name {
        "unknown_col" => ColumnId::new_for_test(1),
        "degenerate_col" => ColumnId::new_for_test(2),
        "real_col" => ColumnId::new_for_test(3),
        "missing_col" => ColumnId::new_for_test(4),
        _ => ColumnId::new_for_test(100),
    }
}

fn col_ref(name: &str) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: test_col_id(name),
            qualifier: None,
            column: name.to_string(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
    }
}

fn expr_id(expr: &TypedExpr) -> (ScalarArena, ScalarId) {
    let mut arena = ScalarArena::new();
    let id = intern_typed(&mut arena, expr, crate::optimizer::test_optimizer_control()).unwrap();
    (arena, id)
}

#[test]
fn get_expr_ndv_ignores_unknown_ndv() {
    // OQ-3 propagates ColumnStatistic::unknown() for no-stats tables.
    // get_expr_ndv must treat that as "no
    // information" and return the generic expression default.
    let mut column_stats: HashMap<ColumnId, ColumnStatistic> = HashMap::new();
    column_stats.insert(test_col_id("unknown_col"), ColumnStatistic::unknown());
    assert_eq!(
        column_stats[&test_col_id("unknown_col")].ndv_or_legacy_unknown_sentinel_for_test(),
        1.0
    );
    let unknown_expr = col_ref("unknown_col");
    let (arena, unknown_id) = expr_id(&unknown_expr);
    assert_eq!(
        get_expr_ndv(&arena, unknown_id, &column_stats),
        DEFAULT_EXPR_NDV
    );

    // A real singleton NDV (not via unknown()) is used as real metadata.
    column_stats.insert(
        test_col_id("degenerate_col"),
        ColumnStatistic {
            min_value: 0.0,
            max_value: 100.0,
            nulls_fraction: 0.0,
            width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
            ..ColumnStatistic::for_test_with_ndv(1.0, Confidence::Exact)
        },
    );
    let degenerate_expr = col_ref("degenerate_col");
    let (arena, degenerate_id) = expr_id(&degenerate_expr);
    assert_eq!(get_expr_ndv(&arena, degenerate_id, &column_stats), 1.0);

    // A real NDV (> 1) is still used verbatim.
    column_stats.insert(
        test_col_id("real_col"),
        ColumnStatistic {
            min_value: 0.0,
            max_value: 100.0,
            nulls_fraction: 0.0,
            width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
            ..ColumnStatistic::for_test_with_ndv(50.0, Confidence::Exact)
        },
    );
    let real_expr = col_ref("real_col");
    let (arena, real_id) = expr_id(&real_expr);
    assert_eq!(get_expr_ndv(&arena, real_id, &column_stats), 50.0);

    // An unknown column reference (absent from the map) also defaults.
    let missing_expr = col_ref("missing_col");
    let (arena, missing_id) = expr_id(&missing_expr);
    assert_eq!(
        get_expr_ndv(&arena, missing_id, &column_stats),
        DEFAULT_EXPR_NDV
    );
}

#[test]
fn join_key_ndv_uses_wider_fallback() {
    let mut column_stats: HashMap<ColumnId, ColumnStatistic> = HashMap::new();
    column_stats.insert(test_col_id("unknown_col"), ColumnStatistic::unknown());

    let unknown_expr = col_ref("unknown_col");
    let (arena, unknown_id) = expr_id(&unknown_expr);
    let (ndv, confidence) = get_join_key_ndv_with_confidence(&arena, unknown_id, &column_stats);
    assert_eq!(ndv, DEFAULT_JOIN_KEY_NDV);
    assert_eq!(confidence, Confidence::Fallback);

    column_stats.insert(
        test_col_id("real_col"),
        ColumnStatistic {
            ..ColumnStatistic::for_test_with_ndv(50.0, Confidence::Exact)
        },
    );
    let real_expr = col_ref("real_col");
    let (arena, real_id) = expr_id(&real_expr);
    let (ndv, confidence) = get_join_key_ndv_with_confidence(&arena, real_id, &column_stats);
    assert_eq!(ndv, 50.0);
    assert_eq!(confidence, Confidence::Exact);
}

#[test]
fn join_key_ndv_ignores_fallback_column_stats() {
    let mut column_stats: HashMap<ColumnId, ColumnStatistic> = HashMap::new();
    column_stats.insert(
        test_col_id("real_col"),
        ColumnStatistic {
            min_value: 1.0,
            max_value: 10_000.0,
            ..ColumnStatistic::for_test_with_ndv(1_000.0, Confidence::Fallback)
        },
    );

    let expr = col_ref("real_col");
    let (arena, id) = expr_id(&expr);
    let (ndv, confidence) = get_join_key_ndv_with_confidence(&arena, id, &column_stats);

    assert_eq!(ndv, DEFAULT_JOIN_KEY_NDV);
    assert_eq!(confidence, Confidence::Fallback);
}

#[test]
fn filter_ndv_capped_at_output_rows() {
    // NDV cannot exceed surviving rows.
    assert_eq!(cap_ndv_at_rows(1000.0, 50.0), 50.0);
    assert_eq!(cap_ndv_at_rows(30.0, 50.0), 30.0);
}

#[test]
fn join_output_ndv_capped_at_output_rows() {
    assert_eq!(cap_ndv_at_rows(1e6, 8.0), 8.0);
}

#[test]
fn filter_ndv_cap_handles_invalid_inputs_conservatively() {
    assert_eq!(cap_ndv_at_rows(1000.0, 0.0), 1.0);
    assert_eq!(cap_ndv_at_rows(1000.0, f64::NAN), 1.0);
    assert_eq!(cap_ndv_at_rows(1000.0, f64::INFINITY), 1.0);
    assert_eq!(cap_ndv_at_rows(f64::NAN, 50.0), 1.0);
    assert_eq!(cap_ndv_at_rows(f64::INFINITY, 50.0), 1.0);
    assert_eq!(cap_ndv_at_rows(0.5, 50.0), 1.0);
}

#[test]
fn agg_group_rows_uses_damped_product_when_cap_does_not_bind() {
    let expected = 100.0 * 100.0_f64.sqrt() * 100.0_f64.powf(0.25);
    let rows = agg_group_rows(&[100.0, 100.0, 100.0], 1_000_000.0);
    assert!((rows - expected).abs() < 0.000_001);
    assert!(rows < 100.0 * 100.0 * 100.0);
}

#[test]
fn agg_group_rows_weights_larger_ndvs_first() {
    let expected = 10_000.0 * 100.0_f64.sqrt() * 10.0_f64.powf(0.25);
    let rows = agg_group_rows(&[10.0, 10_000.0, 100.0], 1_000_000.0);
    assert!((rows - expected).abs() < 0.000_001);
}

#[test]
fn agg_group_rows_damped_and_capped() {
    let rows = agg_group_rows(&[1_000_000.0, 1_000_000.0], 10_000.0);
    assert_eq!(rows, 10_000.0);
    assert!(rows > 1.0);
}

#[test]
fn agg_group_rows_handles_invalid_inputs_conservatively() {
    assert_eq!(agg_group_rows(&[10.0, 10.0], f64::NAN), 1.0);
    assert_eq!(agg_group_rows(&[10.0, 10.0], f64::INFINITY), 1.0);
    assert_eq!(agg_group_rows(&[f64::INFINITY, 25.0], 1_000.0), 25.0);
}

#[test]
fn agg_group_rows_caps_huge_inputs_at_max_row_count() {
    let rows = agg_group_rows(&[f64::MAX, f64::MAX, f64::MAX], f64::MAX);
    assert!(rows.is_finite());
    assert!(rows <= MAX_ROW_COUNT);
    assert_eq!(rows, MAX_ROW_COUNT);
}

#[test]
fn agg_group_rows_is_stage_idempotent_when_cap_binds() {
    // High NDV (1000) over few rows (200): combined_ndv (1000) > input_rows (200),
    // so the row-count cap BINDS (the case the old child_rows*0.75 cap got wrong).
    // A two-phase aggregate must equal a single-phase one: re-aggregating an
    // already-grouped input must NOT shrink it further (stage-idempotent).
    let ndvs = [1000.0];
    let input = 200.0;

    let single = agg_group_rows(&ndvs, input);
    let local = agg_group_rows(&ndvs, input);
    let global = agg_group_rows(&ndvs, local); // GLOBAL agg runs over LOCAL's output

    assert_eq!(
        single, global,
        "two-phase agg (global over local) must equal single-phase: stage-idempotent"
    );
    assert_eq!(
        single, input,
        "row-count cap must bind at input_rows, not input*0.75"
    );
}
