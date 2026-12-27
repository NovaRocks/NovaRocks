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

//! Selectivity and distinct counts of single expressions.

use super::super::{
    DEFAULT_EXPR_NDV, DEFAULT_JOIN_KEY_NDV, get_expr_ndv_scalar,
    get_join_key_ndv_with_confidence_scalar,
};
use super::estimate_selectivity_for_test;
use crate::analysis::{BinOp, ExprKind, LiteralValue, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::scalar::{ScalarArena, ScalarId};
use crate::optimizer::statistics::*;
use crate::planner::optimizer_bridge::scalar::intern_typed;
use arrow::datatypes::DataType;
use std::collections::HashMap;

fn col(name: &str, id: u32) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId::new_for_test(id),
            qualifier: None,
            column: name.to_string(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    }
}

fn int_lit(value: i64) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Int(value)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    }
}

fn eq(left: TypedExpr, right: TypedExpr) -> TypedExpr {
    crate::common::binary_operator::test_operator(
        BinOp::Eq,
        left,
        right,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn and(left: TypedExpr, right: TypedExpr) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::BooleanConnective {
            left: novarocks_sql_parser::ast::AstBox::new(left),
            op: crate::common::BooleanOp::And,
            right: novarocks_sql_parser::ast::AstBox::new(right),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
    }
}

fn nested(expr: TypedExpr) -> TypedExpr {
    let data_type = expr.value_type.data_type().clone();
    let nullable = expr.value_type.nullable();
    TypedExpr {
        kind: ExprKind::Nested(novarocks_sql_parser::ast::AstBox::new(expr)),
        value_type: novarocks_scalar_types::FunctionValueType::new(data_type, nullable),
    }
}

fn unknown_eq(index: usize) -> TypedExpr {
    let name = format!("c{index}");
    eq(col(&name, index as u32 + 1), int_lit(index as i64))
}

fn and_of_unknown_eq(n: usize) -> TypedExpr {
    let mut predicates = (0..n).map(unknown_eq);
    let first = predicates
        .next()
        .expect("and_of_unknown_eq requires at least one predicate");
    predicates.fold(first, and)
}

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
fn fallback_ndv_does_not_drive_equality_selectivity() {
    let mut stats = HashMap::new();
    stats.insert(
        ColumnId::new_for_test(1),
        ColumnStatistic {
            ..ColumnStatistic::for_test_with_ndv(10_000.0, Confidence::Fallback)
        },
    );
    let predicate = eq(col("c", 1), int_lit(7));

    assert_eq!(
        estimate_selectivity_for_test(&predicate, &stats),
        PREDICATE_UNKNOWN_FILTER
    );
}

#[test]
fn numeric_bounds_drive_equality_when_ndv_is_fallback() {
    let mut stats = HashMap::new();
    stats.insert(
        ColumnId::new_for_test(1),
        ColumnStatistic {
            min_value: 1900.0,
            max_value: 2100.0,
            ..ColumnStatistic::for_test_with_ndv(10_000.0, Confidence::Fallback)
        },
    );
    let predicate = eq(col("d_year", 1), int_lit(1999));

    let selectivity = estimate_selectivity_for_test(&predicate, &stats);

    assert!(
        (selectivity - (1.0 / 201.0)).abs() < 1e-12,
        "expected inclusive numeric-domain selectivity, got {selectivity}"
    );
}

#[test]
fn selected_range_operators_use_the_column_on_either_side() {
    let stats = HashMap::from([(
        ColumnId::new_for_test(1),
        ColumnStatistic {
            min_value: 0.0,
            max_value: 10.0,
            ..ColumnStatistic::for_test_with_ndv(11.0, Confidence::Exact)
        },
    )]);
    // The estimate measures the interval, so its end point adds nothing.
    for (op, expected) in [
        (BinOp::Lt, 0.7),
        (BinOp::Le, 0.7),
        (BinOp::Gt, 0.3),
        (BinOp::Ge, 0.3),
    ] {
        let predicate = crate::common::binary_operator::test_operator(
            op,
            col("range_key", 1),
            int_lit(7),
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        );
        assert_eq!(
            estimate_selectivity_for_test(&predicate, &stats),
            expected,
            "{op:?}"
        );
    }
}

#[test]
fn fallback_ndv_does_not_drive_in_list_selectivity() {
    let mut stats = HashMap::new();
    stats.insert(
        ColumnId::new_for_test(1),
        ColumnStatistic {
            ..ColumnStatistic::for_test_with_ndv(10_000.0, Confidence::Fallback)
        },
    );
    let predicate = crate::common::binary_operator::test_predicate(
        novarocks_scalar_types::OperatorFunction::InList,
        std::iter::once(col("c", 1))
            .chain(vec![int_lit(1), int_lit(2), int_lit(3)])
            .collect(),
    );

    assert_eq!(
        estimate_selectivity_for_test(&predicate, &stats),
        IN_PREDICATE_DEFAULT_FILTER
    );
}

#[test]
fn and_chain_does_not_collapse() {
    // Construct a=? AND b=? AND c=? AND d=? AND e=? with no column stats:
    // each equality falls back to 0.25.
    let preds = and_of_unknown_eq(5);
    let sel = estimate_selectivity_for_test(&preds, &HashMap::new());
    assert!(sel > 0.01, "5x0.25 AND must not collapse to ~0.001: {sel}");
    assert!(sel <= 0.25, "must not exceed strongest conjunct");
}

#[test]
fn nested_and_matches_flat_and_chain() {
    let p1 = unknown_eq(1);
    let p2 = unknown_eq(2);
    let p3 = unknown_eq(3);

    let grouped = and(nested(and(p1.clone(), p2.clone())), p3.clone());
    let flat = and(and(p1, p2), p3);

    let grouped_sel = estimate_selectivity_for_test(&grouped, &HashMap::new());
    let flat_sel = estimate_selectivity_for_test(&flat, &HashMap::new());
    assert!(
        (grouped_sel - flat_sel).abs() < 1e-12,
        "nested AND selectivity {grouped_sel} must match flat AND {flat_sel}"
    );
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
        get_expr_ndv_scalar(&arena, unknown_id, &column_stats),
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
    assert_eq!(
        get_expr_ndv_scalar(&arena, degenerate_id, &column_stats),
        1.0
    );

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
    assert_eq!(get_expr_ndv_scalar(&arena, real_id, &column_stats), 50.0);

    // An unknown column reference (absent from the map) also defaults.
    let missing_expr = col_ref("missing_col");
    let (arena, missing_id) = expr_id(&missing_expr);
    assert_eq!(
        get_expr_ndv_scalar(&arena, missing_id, &column_stats),
        DEFAULT_EXPR_NDV
    );
}

#[test]
fn join_key_ndv_uses_wider_fallback() {
    let mut column_stats: HashMap<ColumnId, ColumnStatistic> = HashMap::new();
    column_stats.insert(test_col_id("unknown_col"), ColumnStatistic::unknown());

    let unknown_expr = col_ref("unknown_col");
    let (arena, unknown_id) = expr_id(&unknown_expr);
    let (ndv, confidence) =
        get_join_key_ndv_with_confidence_scalar(&arena, unknown_id, &column_stats);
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
    let (ndv, confidence) = get_join_key_ndv_with_confidence_scalar(&arena, real_id, &column_stats);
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
    let (ndv, confidence) = get_join_key_ndv_with_confidence_scalar(&arena, id, &column_stats);

    assert_eq!(ndv, DEFAULT_JOIN_KEY_NDV);
    assert_eq!(confidence, Confidence::Fallback);
}
