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

//! Inspect the split between correlated and residual predicates.

use arrow::datatypes::DataType;

use super::*;
use crate::analysis::{ExprKind, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::rewrite::rules::utils::collect_column_id_refs;

fn col_ref(id: ColumnId) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: id,
            qualifier: None,
            column: format!("col_{}", id.0),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    }
}

fn binary_op(
    left: TypedExpr,
    op: impl Into<crate::common::binary_operator::TestOperator>,
    right: TypedExpr,
) -> TypedExpr {
    crate::common::binary_operator::test_operator(
        op,
        left,
        right,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

#[test]
fn partition_splits_correlated_and_residual() {
    // pred = (inner.k == OUTER) AND (inner.v > 5)
    // corr_ids = {OUTER}
    // expect correlated=[inner.k==OUTER], residual=[inner.v>5]
    let inner_k = ColumnId(1); // inner.k
    let outer = ColumnId(100); // OUTER (outer column)
    let inner_v = ColumnId(2); // inner.v

    let lit_5 = TypedExpr {
        kind: ExprKind::Literal(crate::analysis::LiteralValue::Int(5)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    };

    // inner.k == OUTER  (correlated)
    let eq_pred = binary_op(col_ref(inner_k), BinOp::Eq, col_ref(outer));
    // inner.v > 5  (residual)
    let gt_pred = binary_op(col_ref(inner_v), BinOp::Gt, lit_5);
    // combined: (inner.k == OUTER) AND (inner.v > 5)
    let predicate = binary_op(
        eq_pred.clone(),
        crate::common::BooleanOp::And,
        gt_pred.clone(),
    );

    let corr_ids: HashSet<ColumnId> = [outer].into();
    let (correlated, residual) = partition_conjuncts(predicate, &corr_ids);

    assert_eq!(correlated.len(), 1, "expected 1 correlated conjunct");
    assert_eq!(residual.len(), 1, "expected 1 residual conjunct");

    // The correlated conjunct references OUTER
    let corr_refs = collect_column_id_refs(&correlated[0]);
    assert!(
        corr_refs.contains(&outer),
        "correlated conjunct must reference OUTER"
    );

    // The residual conjunct does NOT reference OUTER
    let resid_refs = collect_column_id_refs(&residual[0]);
    assert!(
        !resid_refs.contains(&outer),
        "residual conjunct must not reference OUTER"
    );
}

#[test]
fn all_binary_eq_true_for_eq_conjuncts() {
    let a = ColumnId(1);
    let b = ColumnId(2);
    let eq = binary_op(col_ref(a), BinOp::Eq, col_ref(b));
    assert!(all_binary_eq(&[eq]));
}

#[test]
fn all_binary_eq_false_for_non_eq() {
    let a = ColumnId(1);
    let b = ColumnId(2);
    let gt = binary_op(col_ref(a), BinOp::Gt, col_ref(b));
    assert!(!all_binary_eq(&[gt]));
}

#[test]
fn orient_eq_left_outer() {
    let outer = ColumnId(100);
    let inner = ColumnId(1);
    let eq = binary_op(col_ref(outer), BinOp::Eq, col_ref(inner));
    let corr_ids: HashSet<ColumnId> = [outer].into();
    let result = orient_eq(&eq, &corr_ids);
    assert!(result.is_some());
    let (outer_side, inner_side) = result.unwrap();
    // outer_side should reference outer, inner_side should reference inner
    assert!(collect_column_id_refs(outer_side).contains(&outer));
    assert!(collect_column_id_refs(inner_side).contains(&inner));
}

#[test]
fn orient_eq_right_outer() {
    let outer = ColumnId(100);
    let inner = ColumnId(1);
    // inner == OUTER (outer is on the right side)
    let eq = binary_op(col_ref(inner), BinOp::Eq, col_ref(outer));
    let corr_ids: HashSet<ColumnId> = [outer].into();
    let result = orient_eq(&eq, &corr_ids);
    assert!(result.is_some());
    let (outer_side, inner_side) = result.unwrap();
    // orient_eq normalizes so outer is first
    assert!(collect_column_id_refs(outer_side).contains(&outer));
    assert!(collect_column_id_refs(inner_side).contains(&inner));
}

#[test]
fn orient_eq_none_both_outer() {
    // OUTER_A == OUTER_B: both sides reference corr ids → None
    let outer_a = ColumnId(100);
    let outer_b = ColumnId(101);
    let eq = binary_op(col_ref(outer_a), BinOp::Eq, col_ref(outer_b));
    let corr_ids: HashSet<ColumnId> = [outer_a, outer_b].into();
    assert!(orient_eq(&eq, &corr_ids).is_none());
}

#[test]
fn orient_eq_none_neither_outer() {
    // inner_a == inner_b: neither side references a corr id → None
    let inner_a = ColumnId(1);
    let inner_b = ColumnId(2);
    let outer = ColumnId(100);
    let eq = binary_op(col_ref(inner_a), BinOp::Eq, col_ref(inner_b));
    let corr_ids: HashSet<ColumnId> = [outer].into();
    assert!(orient_eq(&eq, &corr_ids).is_none());
}
