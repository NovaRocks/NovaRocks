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

use super::*;
use crate::common::naa::NaaAuthorFacts;
use arrow::datatypes::DataType;
use novarocks_scalar_types::FunctionValueType;

fn intern(arena: &mut ScalarArena, node: ScalarNode, ty: DataType, nullable: bool) -> ScalarId {
    arena
        .intern_observed(
            node,
            FunctionValueType::new(ty, nullable),
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap()
}
fn column(arena: &mut ScalarArena, id: u32, nullable: bool) -> ScalarId {
    intern(
        arena,
        ScalarNode::ColumnRef(ColumnId::new_for_test(id)),
        DataType::Int32,
        nullable,
    )
}
fn binary(
    arena: &mut ScalarArena,
    left: ScalarId,
    op: impl Into<crate::common::binary_operator::TestOperator>,
    right: ScalarId,
    _ty: DataType,
    _nullable: bool,
) -> ScalarId {
    arena.test_intern_operator(
        op,
        left,
        right,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}
fn comparison(arena: &mut ScalarArena) -> ScalarId {
    let left = column(arena, 1, true);
    let right = column(arena, 2, true);
    binary(
        arena,
        left,
        crate::common::BinOp::Eq,
        right,
        DataType::Boolean,
        true,
    )
}
fn scope(arena: &mut ScalarArena, nullable: bool, null_safe: bool) -> ScalarId {
    let left = column(arena, 3, nullable);
    let right = column(arena, 4, nullable);
    binary(
        arena,
        left,
        if null_safe {
            crate::common::BinOp::EqForNull
        } else {
            crate::common::BinOp::Eq
        },
        right,
        DataType::Boolean,
        nullable && !null_safe,
    )
}
fn throwing(arena: &mut ScalarArena) -> ScalarId {
    let left = intern(
        arena,
        ScalarNode::ColumnRef(ColumnId::new_for_test(5)),
        DataType::Decimal128(9, 0),
        false,
    );
    let right = intern(
        arena,
        ScalarNode::ColumnRef(ColumnId::new_for_test(6)),
        DataType::Decimal128(9, 0),
        false,
    );
    let product = binary(
        arena,
        left,
        crate::common::BinOp::Mul,
        right,
        DataType::Decimal128(9, 0),
        false,
    );
    binary(
        arena,
        product,
        crate::common::BinOp::Eq,
        left,
        DataType::Boolean,
        false,
    )
}
fn admit(arena: &mut ScalarArena, op: &LogicalJoinOp) -> Option<ScalarJoinCondition> {
    null_aware_hash_condition(
        op,
        &[1, 3, 5].into_iter().map(ColumnId::new_for_test).collect(),
        &[2, 4, 6].into_iter().map(ColumnId::new_for_test).collect(),
        arena,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap()
}
fn authored(
    arena: &mut ScalarArena,
    comparison: ScalarId,
    eligibility: Option<ScalarId>,
) -> LogicalJoinOp {
    let predicate = eligibility
        .map(|e| {
            binary(
                arena,
                comparison,
                crate::common::BooleanOp::And,
                e,
                DataType::Boolean,
                true,
            )
        })
        .unwrap_or(comparison);
    LogicalJoinOp {
        output_columns: None,
        join_type: JoinKind::NullAwareLeftAnti,
        condition: Some(predicate),
        naa_author: Some(NaaAuthorFacts {
            update_target: false,
            canonical_json: false,
            member_relation: novarocks_scalar_types::KeyRelation::Equal,
            comparison,
            eligibility,
        }),
    }
}

#[test]
fn missing_author_is_not_reconstructed_from_orientable_equalities() {
    let mut arena = ScalarArena::new();
    let c = comparison(&mut arena);
    let op = LogicalJoinOp {
        output_columns: None,
        join_type: JoinKind::NullAwareLeftAnti,
        condition: Some(c),
        naa_author: None,
    };
    assert!(admit(&mut arena, &op).is_none());
}

#[test]
fn scope_and_value_keep_distinct_roles_and_equality_modes() {
    for null_safe in [false, true] {
        let mut arena = ScalarArena::new();
        let c = comparison(&mut arena);
        let e = scope(&mut arena, true, null_safe);
        let op = authored(&mut arena, c, Some(e));
        let condition = admit(&mut arena, &op).unwrap();
        let novarocks_physical_plan::HashJoinCondition::NullAwareEqual {
            member_relation: _,
            value_equal_keys,
            scope_keys,
            eligibility,
        } = condition
        else {
            panic!("authored NAA must keep its closed condition")
        };
        assert_eq!(value_equal_keys.len(), 1);
        assert_eq!(scope_keys.len(), 1);
        assert!(!value_equal_keys[0].null_safe);
        assert_eq!(scope_keys[0].null_safe, null_safe);
        assert!(eligibility.is_none());
        assert_ne!(value_equal_keys[0].left, scope_keys[0].left);
    }
}

#[test]
fn nullable_scope_excludes_unknown_and_keeps_remaining_eligibility() {
    let mut arena = ScalarArena::new();
    let c = comparison(&mut arena);
    let s = scope(&mut arena, true, false);
    let r = throwing(&mut arena);
    assert!(arena.effects(r).may_raise_data());
    let e = binary(
        &mut arena,
        s,
        crate::common::BooleanOp::And,
        r,
        DataType::Boolean,
        true,
    );
    let op = authored(&mut arena, c, Some(e));
    let condition = admit(&mut arena, &op).unwrap();
    let scope = condition.scope_keys().unwrap();
    assert_eq!(scope.len(), 1);
    assert!(!scope[0].null_safe);
    assert!(arena.nullable(scope[0].left) && arena.nullable(scope[0].right));
    assert_eq!(*condition.residual(), Some(r));
    let comparison = &condition.keys()[0];
    assert!(arena.nullable(comparison.left) && arena.nullable(comparison.right));
    assert!(!comparison.null_safe);
}

#[test]
fn scope_keys_preserve_ordinary_and_null_safe_equality() {
    for null_safe in [false, true] {
        let mut arena = ScalarArena::new();
        let c = comparison(&mut arena);
        let s = scope(&mut arena, null_safe, null_safe);
        let r = throwing(&mut arena);
        let e = binary(
            &mut arena,
            s,
            crate::common::BooleanOp::And,
            r,
            DataType::Boolean,
            false,
        );
        let op = authored(&mut arena, c, Some(e));
        let condition = admit(&mut arena, &op).unwrap();
        assert_eq!(condition.scope_keys().unwrap().len(), 1);
        assert_eq!(*condition.residual(), Some(r));
    }
}

#[test]
fn later_scope_key_does_not_change_nullable_value_comparison() {
    let mut arena = ScalarArena::new();
    let c = comparison(&mut arena);
    let s = scope(&mut arena, false, false);
    let r = throwing(&mut arena);
    assert!(arena.effects(r).may_raise_data());
    let e = binary(
        &mut arena,
        r,
        crate::common::BooleanOp::And,
        s,
        DataType::Boolean,
        false,
    );
    let op = authored(&mut arena, c, Some(e));
    let condition = admit(&mut arena, &op).unwrap();
    let scope = condition.scope_keys().unwrap();
    assert_eq!(scope.len(), 1);
    assert!(!scope[0].null_safe);
    assert!(!arena.nullable(scope[0].left) && !arena.nullable(scope[0].right));
    assert_eq!(*condition.residual(), Some(r));
    let comparison = &condition.keys()[0];
    assert!(arena.nullable(comparison.left) && arena.nullable(comparison.right));
    assert!(!comparison.null_safe);
}

#[test]
fn author_distinguishes_comparison_from_eligibility_in_either_order() {
    let mut arena = ScalarArena::new();
    let c = comparison(&mut arena);
    let e = scope(&mut arena, false, false);
    let predicate = binary(
        &mut arena,
        e,
        crate::common::BooleanOp::And,
        c,
        DataType::Boolean,
        true,
    );
    let mut op = authored(&mut arena, c, Some(e));
    op.condition = Some(predicate);
    let admitted = admit(&mut arena, &op).unwrap();
    assert_eq!(admitted.keys().len(), 1);
    assert_eq!(admitted.partition_keys().len(), 1);
}

#[test]
fn mixed_side_comparison_operand_cannot_be_oriented() {
    let mut arena = ScalarArena::new();
    let c = throwing(&mut arena);
    let op = authored(&mut arena, c, None);
    assert!(admit(&mut arena, &op).is_none());
}

#[test]
fn inconsistent_boolean_result_annotation_cannot_override_the_bound_comparison() {
    let mut arena = ScalarArena::new();
    let c = comparison(&mut arena);
    let scope = scope(&mut arena, true, false);
    let node = arena.node(scope).clone();
    // A mismatched result declaration must fail the overload check.
    let scope = intern(&mut arena, node, DataType::Boolean, false);
    let r = throwing(&mut arena);
    let e = binary(
        &mut arena,
        scope,
        crate::common::BooleanOp::And,
        r,
        DataType::Boolean,
        true,
    );
    let op = authored(&mut arena, c, Some(e));
    let admitted = admit(&mut arena, &op).unwrap();
    let novarocks_physical_plan::HashJoinCondition::NullAwareEqual {
        scope_keys,
        eligibility,
        ..
    } = admitted
    else {
        panic!("expected an explicit NAA condition")
    };
    assert!(scope_keys.is_empty());
    assert_eq!(eligibility, Some(e));
}

#[test]
fn orientable_fallible_equality_is_neither_a_value_nor_a_scope_key() {
    let mut arena = ScalarArena::new();
    let left = column(&mut arena, 5, false);
    let right = column(&mut arena, 6, false);
    let divide = binary(
        &mut arena,
        left,
        crate::common::BinOp::Div,
        left,
        DataType::Int32,
        false,
    );
    let checked = binary(
        &mut arena,
        divide,
        crate::common::BinOp::Eq,
        right,
        DataType::Boolean,
        false,
    );
    assert!(arena.effects(checked).may_fail());
    let op = authored(&mut arena, checked, None);
    assert!(admit(&mut arena, &op).is_none());
    let c = comparison(&mut arena);
    let op = authored(&mut arena, c, Some(checked));
    let admitted = admit(&mut arena, &op).unwrap();
    assert!(admitted.scope_keys().unwrap().is_empty());
    assert_eq!(*admitted.residual(), Some(checked));

    let ordinary = ordinary_hash_condition(
        checked,
        &mut arena,
        &HashSet::from([ColumnId::new_for_test(5)]),
        &HashSet::from([ColumnId::new_for_test(6)]),
        [&[], &[]],
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(ordinary.keys().len(), 1);
    assert!(!ordinary.keys()[0].facts.runtime_filter_eligible);
}

#[test]
fn left_mark_keeps_scope_and_multiple_value_comparisons_distinct() {
    let mut arena = ScalarArena::new();
    let [left, right] = [1, 2].map(|id| {
        intern(
            &mut arena,
            ScalarNode::ColumnRef(ColumnId::new_for_test(id)),
            DataType::Binary,
            true,
        )
    });
    let c = binary(
        &mut arena,
        left,
        crate::common::BinOp::Eq,
        right,
        DataType::Boolean,
        true,
    );
    let s = scope(&mut arena, true, false);
    let mark = JoinKind::LeftMark {
        nullable: true,
        mark: ColumnId::new_for_test(7),
    };
    let mut op = authored(&mut arena, c, None);
    op.join_type = mark;
    assert_eq!(admit(&mut arena, &op).unwrap().keys().len(), 1);
    let mut scoped = authored(&mut arena, c, Some(s));
    scoped.join_type = mark;
    let condition = admit(&mut arena, &scoped).unwrap();
    assert_eq!(condition.keys().len(), 1);
    assert_eq!(condition.partition_keys().len(), 1);
    let both = binary(
        &mut arena,
        c,
        crate::common::BooleanOp::And,
        s,
        DataType::Boolean,
        true,
    );
    let mut multi = authored(&mut arena, both, None);
    assert_eq!(admit(&mut arena, &multi).unwrap().keys().len(), 2);
    multi.join_type = mark;
    let condition = admit(&mut arena, &multi).unwrap();
    assert_eq!(condition.keys().len(), 2);
    assert!(condition.partition_keys().is_empty());
}
