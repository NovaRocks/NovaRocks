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

//! Inspect the selectivity floor and the confidence assigned to the estimate.

use super::*;
use crate::analysis::{BinOp, ExprKind, LiteralValue, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::scalar::ScalarArena;

use crate::optimizer::statistics::Confidence;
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

fn assert_finite_non_negative(rows: f64) {
    assert!(rows.is_finite(), "row count must be finite: {rows}");
    assert!(rows >= 0.0, "row count must be non-negative: {rows}");
}

fn estimate_typed(expr: &TypedExpr, column_stats: &HashMap<ColumnId, ColumnStatistic>) -> f64 {
    let mut arena = ScalarArena::new();
    let id = intern_typed(&mut arena, expr, crate::optimizer::test_optimizer_control()).unwrap();
    estimate_selectivity(&arena, id, column_stats)
}

#[test]
fn tiny_selectivity_floors_and_downgrades() {
    let (rows, conf) = apply_filter(1000.0, Confidence::Exact, 1e-6);
    assert_eq!(rows, 1.0);
    assert_eq!(conf, Confidence::Fallback);
}

#[test]
fn valid_non_floor_filters_derive_confidence() {
    let (rows, conf) = apply_filter(1000.0, Confidence::Exact, 0.5);
    assert_eq!(rows, 500.0);
    assert_eq!(conf, Confidence::Estimated);

    let (fallback_rows, fallback_conf) = apply_filter(1000.0, Confidence::Fallback, 0.5);
    assert_eq!(fallback_rows, 500.0);
    assert_eq!(fallback_conf, Confidence::Fallback);
}

#[test]
fn invalid_filter_inputs_return_finite_fallback_rows() {
    let cases = [
        (1000.0, f64::NAN, 0.0),
        (1000.0, f64::INFINITY, 1000.0),
        (f64::NAN, 0.5, 0.0),
        (-10.0, 0.5, 0.0),
        (1000.0, -0.5, 0.0),
    ];

    for (child_rows, selectivity, expected_rows) in cases {
        let (rows, conf) = apply_filter(child_rows, Confidence::Exact, selectivity);
        assert_finite_non_negative(rows);
        assert_eq!(
            rows, expected_rows,
            "child_rows={child_rows}, selectivity={selectivity}"
        );
        assert_eq!(
            conf,
            Confidence::Fallback,
            "child_rows={child_rows}, selectivity={selectivity}"
        );
    }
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

    assert_eq!(estimate_typed(&predicate, &stats), PREDICATE_UNKNOWN_FILTER);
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

    let selectivity = estimate_typed(&predicate, &stats);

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
    for (op, expected) in [
        (BinOp::Lt, 0.7),
        (BinOp::Le, 0.8),
        (BinOp::Gt, 0.3),
        (BinOp::Ge, 0.4),
    ] {
        let predicate = crate::common::binary_operator::test_operator(
            op,
            col("range_key", 1),
            int_lit(7),
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        );
        assert_eq!(estimate_typed(&predicate, &stats), expected, "{op:?}");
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
        estimate_typed(&predicate, &stats),
        IN_PREDICATE_DEFAULT_FILTER
    );
}

#[test]
fn and_chain_does_not_collapse() {
    // Construct a=? AND b=? AND c=? AND d=? AND e=? with no column stats:
    // each equality falls back to 0.25.
    let preds = and_of_unknown_eq(5);
    let sel = estimate_typed(&preds, &HashMap::new());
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

    let grouped_sel = estimate_typed(&grouped, &HashMap::new());
    let flat_sel = estimate_typed(&flat, &HashMap::new());
    assert!(
        (grouped_sel - flat_sel).abs() < 1e-12,
        "nested AND selectivity {grouped_sel} must match flat AND {flat_sel}"
    );
}
