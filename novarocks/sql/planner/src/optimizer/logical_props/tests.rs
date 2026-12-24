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

//! Check logical properties inferred on internal operator trees.

use super::*;
use crate::common::LiteralValue;
use crate::optimizer::memo::MExpr;
use crate::optimizer::operator::{
    FilterOp, JoinDistribution, LogicalJoinOp, PhysicalHashJoinEqCondition, PhysicalHashJoinOp,
    ScanOp,
};
use crate::optimizer::statistics::Confidence;
use crate::planner::table::TableDef;
use std::collections::HashMap;

fn col(arena: &mut ScalarArena, id: u32) -> ScalarId {
    arena.intern(
        ScalarNode::ColumnRef(ColumnId(id)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    )
}

fn lit(arena: &mut ScalarArena, value: i64) -> ScalarId {
    arena.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Int(value))),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    )
}

fn binary(
    arena: &mut ScalarArena,
    op: impl Into<crate::common::binary_operator::TestOperator>,
    left: ScalarId,
    right: ScalarId,
) -> ScalarId {
    arena.test_intern_operator(
        op,
        left,
        right,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn eq(arena: &mut ScalarArena, left: ScalarId, right: ScalarId) -> ScalarId {
    binary(arena, BinOp::Eq, left, right)
}

fn eq_for_null(arena: &mut ScalarArena, left: ScalarId, right: ScalarId) -> ScalarId {
    binary(arena, BinOp::EqForNull, left, right)
}

fn and(arena: &mut ScalarArena, left: ScalarId, right: ScalarId) -> ScalarId {
    binary(arena, crate::common::BooleanOp::And, left, right)
}

fn eq_cols(arena: &mut ScalarArena, left: u32, right: u32) -> ScalarId {
    let left = col(arena, left);
    let right = col(arena, right);
    eq(arena, left, right)
}

fn null_safe_eq_cols(arena: &mut ScalarArena, left: u32, right: u32) -> ScalarId {
    let left = col(arena, left);
    let right = col(arena, right);
    eq_for_null(arena, left, right)
}

fn eq_col_lit(arena: &mut ScalarArena, column: u32, value: i64) -> ScalarId {
    let column = col(arena, column);
    let value = lit(arena, value);
    eq(arena, column, value)
}

fn output(id: u32, name: &str) -> OutputColumn {
    OutputColumn {
        column_id: ColumnId(id),
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

        is_internal: false,
    }
}

fn scan_group(memo: &mut Memo, id: u32, name: &str) -> GroupId {
    memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalScan(ScanOp {
            database: "db".to_string(),
            table: TableDef {
                name: format!("t{id}"),
                columns: Vec::new(),
                iceberg_row_lineage_metadata_columns: Vec::new(),
                source: crate::compiler::mv_rewrite::test_scan_source(
                    crate::planner::table::SqlScanKind::ConnectorRead,
                ),
            },
            alias: None,
            stats_ref: None,
            columns: vec![output(id, name)],
            predicates: Vec::new(),
            required_columns: None,
            mv_rewritten_from: None,
        }),
        children: Vec::new(),
    })
}

#[test]
fn collect_strict_column_equalities_reads_top_level_and() {
    let mut arena = ScalarArena::new();
    let col_eq = eq_cols(&mut arena, 1, 2);
    let literal_eq = eq_col_lit(&mut arena, 1, 10);
    let predicate = and(&mut arena, col_eq, literal_eq);
    assert_eq!(
        collect_strict_column_equalities(&arena, predicate),
        vec![(ColumnId(1), ColumnId(2))]
    );
    assert_eq!(collect_literal_equalities(&arena, predicate).len(), 1);
}

#[test]
fn collect_strict_column_equalities_ignores_null_safe_equality() {
    let mut arena = ScalarArena::new();
    let strict_eq = eq_cols(&mut arena, 1, 2);
    let null_safe_eq = null_safe_eq_cols(&mut arena, 3, 4);
    let predicate = and(&mut arena, strict_eq, null_safe_eq);
    assert_eq!(
        collect_strict_column_equalities(&arena, predicate),
        vec![(ColumnId(1), ColumnId(2))]
    );
}

#[test]
fn filter_derivation_merges_column_equality() {
    let mut memo = Memo::new();
    let child = scan_group(&mut memo, 1, "a");
    memo.groups[child].logical_props = Some(LogicalProperties::new(
        vec![output(1, "a"), output(2, "b")],
        100.0,
    ));
    let predicate = eq_cols(&mut memo.scalars, 1, 2);
    let filter = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalFilter(FilterOp { predicate }),
        children: vec![child],
    });
    let props = derive_for_group(
        &memo,
        filter,
        vec![output(1, "a"), output(2, "b")],
        Statistics {
            output_row_count: 50.0,
            row_count_confidence: Confidence::Estimated,
            ..Default::default()
        },
    );
    let class = props
        .equivalence_classes
        .class_containing(ColumnId(1))
        .expect("filter equivalence class");
    assert_eq!(
        class.iter().collect::<Vec<_>>(),
        vec![ColumnId(1), ColumnId(2)]
    );
}

#[test]
fn filter_derivation_ignores_null_safe_column_equality() {
    let mut memo = Memo::new();
    let child = scan_group(&mut memo, 1, "a");
    memo.groups[child].logical_props = Some(LogicalProperties::new(
        vec![output(1, "a"), output(2, "b")],
        100.0,
    ));
    let predicate = null_safe_eq_cols(&mut memo.scalars, 1, 2);
    let filter = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalFilter(FilterOp { predicate }),
        children: vec![child],
    });
    let props = derive_for_group(
        &memo,
        filter,
        vec![output(1, "a"), output(2, "b")],
        Statistics {
            output_row_count: 50.0,
            row_count_confidence: Confidence::Estimated,
            ..Default::default()
        },
    );
    assert!(
        props
            .equivalence_classes
            .class_containing(ColumnId(1))
            .is_none(),
        "null-safe equality must not populate the strict equivalence store"
    );
}

#[test]
fn inner_join_derivation_merges_cross_side_equality() {
    let mut memo = Memo::new();
    let left = scan_group(&mut memo, 1, "lk");
    let right = scan_group(&mut memo, 2, "rk");
    memo.groups[left].logical_props = Some(LogicalProperties::new(vec![output(1, "lk")], 10.0));
    memo.groups[right].logical_props = Some(LogicalProperties::new(vec![output(2, "rk")], 10.0));
    let condition = eq_cols(&mut memo.scalars, 1, 2);
    let join = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalJoin(LogicalJoinOp {
            naa_author: None,
            join_type: JoinKind::Inner,
            condition: Some(condition),
        }),
        children: vec![left, right],
    });
    let props = derive_for_group(
        &memo,
        join,
        vec![output(1, "lk"), output(2, "rk")],
        Statistics {
            output_row_count: 10.0,
            row_count_confidence: Confidence::Estimated,
            ..Default::default()
        },
    );
    let class = props
        .equivalence_classes
        .class_containing(ColumnId(2))
        .expect("join equivalence class");
    assert_eq!(
        class.iter().collect::<Vec<_>>(),
        vec![ColumnId(1), ColumnId(2)]
    );
}

#[test]
fn left_join_derivation_does_not_merge_cross_side_equality() {
    let mut memo = Memo::new();
    let left = scan_group(&mut memo, 1, "lk");
    let right = scan_group(&mut memo, 2, "rk");
    memo.groups[left].logical_props = Some(LogicalProperties::new(vec![output(1, "lk")], 10.0));
    memo.groups[right].logical_props = Some(LogicalProperties::new(vec![output(2, "rk")], 10.0));
    let condition = eq_cols(&mut memo.scalars, 1, 2);
    let join = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalJoin(LogicalJoinOp {
            naa_author: None,
            join_type: JoinKind::LeftOuter,
            condition: Some(condition),
        }),
        children: vec![left, right],
    });
    let props = derive_for_group(
        &memo,
        join,
        vec![output(1, "lk"), output(2, "rk")],
        Statistics {
            output_row_count: 10.0,
            row_count_confidence: Confidence::Estimated,
            ..Default::default()
        },
    );
    assert!(
        props
            .equivalence_classes
            .class_containing(ColumnId(1))
            .is_none()
    );
    assert!(
        props
            .equivalence_classes
            .class_containing(ColumnId(2))
            .is_none()
    );
}

#[test]
fn physical_hash_join_derivation_skips_null_safe_hash_key() {
    let mut memo = Memo::new();
    let left = scan_group(&mut memo, 1, "lk");
    let right = scan_group(&mut memo, 2, "rk");
    memo.groups[left].logical_props = Some(LogicalProperties::new(vec![output(1, "lk")], 10.0));
    memo.groups[right].logical_props = Some(LogicalProperties::new(vec![output(2, "rk")], 10.0));
    let left_key = col(&mut memo.scalars, 1);
    let right_key = col(&mut memo.scalars, 2);
    let join = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalHashJoin(PhysicalHashJoinOp {
            join_type: JoinKind::Inner,
            build_side: crate::optimizer::operator::HashJoinBuildSide::Right,
            distribution: JoinDistribution::Broadcast,
            condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
                keys: vec![PhysicalHashJoinEqCondition {
                    facts: crate::optimizer::operator::HashJoinKeyFacts::new(true),
                    left: left_key,
                    right: right_key,
                    null_safe: true,
                    match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
                }],
                residual: None,
            },
        }),
        children: vec![left, right],
    });
    let props = derive_for_group(
        &memo,
        join,
        vec![output(1, "lk"), output(2, "rk")],
        Statistics {
            output_row_count: 10.0,
            row_count_confidence: Confidence::Estimated,
            ..Default::default()
        },
    );
    assert!(
        props
            .equivalence_classes
            .class_containing(ColumnId(1))
            .is_none(),
        "null-safe hash join key must not populate the strict equivalence store"
    );
}

#[test]
fn physical_hash_join_derivation_keeps_only_substitutable_hash_keys() {
    use novarocks_scalar_types::JoinKeyMatch;
    for (ty, match_relation, expected) in [
        (DataType::Int64, JoinKeyMatch::Grouping, true),
        (DataType::Float64, JoinKeyMatch::IeeeFloat, false),
    ] {
        let mut memo = Memo::new();
        let left = scan_group(&mut memo, 1, "lk");
        let right = scan_group(&mut memo, 2, "rk");
        memo.groups[left].logical_props = Some(LogicalProperties::new(vec![output(1, "lk")], 10.0));
        memo.groups[right].logical_props =
            Some(LogicalProperties::new(vec![output(2, "rk")], 10.0));
        let value_type = novarocks_scalar_types::FunctionValueType::new(ty, false);
        let [left_key, right_key] = [1, 2].map(|id| {
            memo.scalars
                .intern(ScalarNode::ColumnRef(ColumnId(id)), value_type.clone())
        });
        let join = memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: Operator::PhysicalHashJoin(PhysicalHashJoinOp {
                join_type: JoinKind::Inner,
                build_side: crate::optimizer::operator::HashJoinBuildSide::Right,
                distribution: JoinDistribution::Broadcast,
                condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
                    keys: vec![PhysicalHashJoinEqCondition {
                        facts: crate::optimizer::operator::HashJoinKeyFacts::new(true),
                        left: left_key,
                        right: right_key,
                        null_safe: false,
                        match_relation,
                    }],
                    residual: None,
                },
            }),
            children: vec![left, right],
        });
        let props = derive_for_group(
            &memo,
            join,
            vec![output(1, "lk"), output(2, "rk")],
            Statistics {
                output_row_count: 10.0,
                row_count_confidence: Confidence::Estimated,
                ..Default::default()
            },
        );
        assert_eq!(
            props
                .equivalence_classes
                .class_containing(ColumnId(1))
                .is_some_and(|class| class.contains(ColumnId(2))),
            expected
        );
    }
}

fn cv_node(
    array: std::sync::Arc<dyn arrow::array::Array>,
    ordinal: u32,
    logical: novarocks_scalar_types::ValueLogicalType,
    nullable: bool,
    metadata: &str,
) -> (ScalarArena, ScalarId, novarocks_functions::ConstantValue) {
    let ty = novarocks_scalar_types::FunctionValueType::try_from_legacy_declared_projection(
        array.data_type().clone(),
        nullable,
        logical,
    )
    .expect("valid temporary legacy value projection");
    let field = arrow::datatypes::Field::new("selected", ty.data_type().clone(), nullable)
        .with_metadata(HashMap::from([("provider".into(), metadata.into())]));
    let value = novarocks_functions::ConstantPool::try_new(
        std::sync::Arc::new(field),
        ty.clone(),
        array.to_data(),
        crate::constant::test_constant_policy(),
        novarocks_scalar_types::CompilePhase::Validate,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap()
    .value(ordinal)
    .unwrap();
    let mut arena = ScalarArena::new();
    let id = arena
        .intern_observed(
            ScalarNode::Constant(value.clone()),
            ty,
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
    (arena, id, value)
}

#[test]
fn literal_identity_compares_selected_cv_and_complete_source_without_pool_or_scalar_id_keys() {
    use arrow::array::{Int64Array, LargeBinaryArray};
    use novarocks_scalar_types::ValueLogicalType;
    use std::sync::Arc;
    let (left, l, lv) = cv_node(
        Arc::new(Int64Array::from(vec![99, 7])),
        1,
        ValueLogicalType::Physical,
        false,
        "same",
    );
    let (right, r, rv) = cv_node(
        Arc::new(Int64Array::from(vec![7, -20, 8])),
        0,
        ValueLogicalType::Physical,
        false,
        "same",
    );
    assert_ne!(lv.pool().backing_identity(), rv.pool().backing_identity());
    assert_ne!(lv.ordinal(), rv.ordinal());
    assert!(
        literal_equal_observed(
            &left,
            l,
            &right,
            r,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
    );
    let mut different = ScalarArena::new();
    let different_id = different
        .intern_observed(
            ScalarNode::Constant(rv.pool().value(2).unwrap()),
            rv.value_type().clone(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
    assert_eq!(
        l, different_id,
        "same arena-local number does not imply the same selected value"
    );
    assert!(
        !literal_equal_observed(
            &left,
            l,
            &different,
            different_id,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
    );
    let mut same_pool = ScalarArena::new();
    let selected = same_pool
        .intern_observed(
            ScalarNode::Constant(rv.clone()),
            rv.value_type().clone(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
    let other = same_pool
        .intern_observed(
            ScalarNode::Constant(rv.pool().value(2).unwrap()),
            rv.value_type().clone(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
    assert!(
        !literal_equal_observed(
            &same_pool,
            selected,
            &same_pool,
            other,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
    );
    for (other_nullable, other_fact, expected_equal) in
        [(true, "same", false), (false, "different", true)]
    {
        let (other_arena, other_id, _) = cv_node(
            Arc::new(Int64Array::from(vec![7])),
            0,
            ValueLogicalType::Physical,
            other_nullable,
            other_fact,
        );
        assert_eq!(
            literal_equal_observed(
                &left,
                l,
                &other_arena,
                other_id,
                crate::optimizer::test_optimizer_control()
            )
            .unwrap(),
            expected_equal
        );
    }
    let bytes = Arc::new(LargeBinaryArray::from(vec![b"\x02\x44\x04same".as_slice()]));
    let (binary, binary_id, _) =
        cv_node(bytes.clone(), 0, ValueLogicalType::Physical, false, "same");
    let (json, json_id, _) = cv_node(bytes, 0, ValueLogicalType::Json, false, "same");
    assert!(
        !literal_equal_observed(
            &binary,
            binary_id,
            &json,
            json_id,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
    );
}

#[test]
fn literal_identity_keeps_legacy_syntax_nan_zero_rules_without_implicit_cv_interchange() {
    use arrow::array::{Float64Array, Int64Array};
    use novarocks_scalar_types::ValueLogicalType;
    use std::sync::Arc;
    let mut left = ScalarArena::new();
    let mut right = ScalarArena::new();
    let ty = novarocks_scalar_types::FunctionValueType::new(DataType::Float64, false);
    let a = left.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Float(f64::from_bits(
            0x7ff8000000000001,
        )))),
        ty.clone(),
    );
    let b = right.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Float(f64::from_bits(
            0x7ff8000000000002,
        )))),
        ty.clone(),
    );
    assert!(
        literal_equal_observed(
            &left,
            a,
            &right,
            b,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
    );
    let zero = left.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Float(0.0))),
        ty.clone(),
    );
    let negative_zero = right.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Float(-0.0))),
        ty,
    );
    assert!(
        !literal_equal_observed(
            &left,
            zero,
            &right,
            negative_zero,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
    );
    let (first, first_id, _) = cv_node(
        Arc::new(Float64Array::from(vec![f64::from_bits(0x7ff8000000000001)])),
        0,
        ValueLogicalType::Physical,
        false,
        "same",
    );
    let (second, second_id, _) = cv_node(
        Arc::new(Float64Array::from(vec![f64::from_bits(0x7ff8000000000002)])),
        0,
        ValueLogicalType::Physical,
        false,
        "same",
    );
    assert!(
        !literal_equal_observed(
            &first,
            first_id,
            &second,
            second_id,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
    );
    let syntax = lit(&mut left, 7);
    let (cv_arena, cv_id, _) = cv_node(
        Arc::new(Int64Array::from(vec![7])),
        0,
        ValueLogicalType::Physical,
        false,
        "same",
    );
    assert!(
        !literal_equal_observed(
            &left,
            syntax,
            &cv_arena,
            cv_id,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
    );
    assert!(
        !literal_equal_observed(
            &cv_arena,
            cv_id,
            &left,
            syntax,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
    );
}

#[test]
fn coerced_and_floating_point_keys_do_not_grant_partition_substitution() {
    use novarocks_scalar_types::{
        CharacterKind, CharacterType, FunctionValueType, ValueKind, ValueLayout, ValueTypeRef,
        ValueTypeStorageLifetime,
    };
    let varchar = |width| {
        let storage = ValueTypeStorageLifetime::pure();
        FunctionValueType::try_from_value(
            ValueTypeRef::try_new(
                ValueKind::BoundedCharacter(
                    CharacterType::new(CharacterKind::Varchar, width).unwrap(),
                ),
                false,
                storage.clone(),
            )
            .unwrap(),
            ValueLayout::try_new(&DataType::Utf8, storage).unwrap(),
        )
        .unwrap()
    };
    let ty = |data_type| FunctionValueType::new(data_type, false);
    for types in [
        [ty(DataType::Int32), ty(DataType::Int64)],
        [varchar(5), varchar(10)],
        [ty(DataType::Float64), ty(DataType::Float64)],
    ] {
        let mut arena = ScalarArena::new();
        let left = arena.intern(ScalarNode::ColumnRef(ColumnId(1)), types[0].clone());
        let right = arena.intern(ScalarNode::ColumnRef(ColumnId(2)), types[1].clone());
        let condition = eq(&mut arena, left, right);
        assert!(
            collect_strict_column_equalities(&arena, condition).is_empty(),
            "{types:?}"
        );
    }
}

#[test]
fn a_scan_guarantees_the_equalities_it_filters_on() {
    let mut memo = Memo::new();
    let scan = scan_group(&mut memo, 1, "a");
    let equality = eq_cols(&mut memo.scalars, 1, 2);
    let null_safe = null_safe_eq_cols(&mut memo.scalars, 2, 3);
    let Operator::LogicalScan(op) = &mut memo.groups[scan].logical_exprs[0].op else {
        unreachable!()
    };
    op.predicates = vec![equality, null_safe];
    let props = derive_for_group(
        &memo,
        scan,
        vec![output(1, "a"), output(2, "b"), output(3, "c")],
        Statistics::default(),
    );
    assert_eq!(classes(&props), vec![vec![1, 2]]);
}

fn classes(props: &LogicalProperties) -> Vec<Vec<u32>> {
    let mut classes: Vec<Vec<u32>> = props
        .equivalence_classes
        .classes()
        .iter()
        .map(|class| class.iter().map(|id| id.0).collect())
        .collect();
    classes.sort();
    classes
}

#[test]
fn joins_pass_on_equalities_of_the_rows_they_keep() {
    let mut memo = Memo::new();
    let mut side = |a, b| {
        let group = scan_group(&mut memo, a, "x");
        let mut props = LogicalProperties::new(vec![output(a, "x"), output(b, "y")], 10.);
        props
            .equivalence_classes
            .merge_pair(ColumnId(a), ColumnId(b));
        memo.groups[group].logical_props = Some(props);
        group
    };
    let (left, right) = (side(1, 2), side(3, 4));
    let condition = eq_cols(&mut memo.scalars, 1, 3);
    let (l, r) = (vec![1, 2], vec![3, 4]);
    for (kind, expected) in [
        (JoinKind::Inner, vec![vec![1, 2, 3, 4]]),
        (JoinKind::Cross, vec![l.clone(), r.clone()]),
        (JoinKind::LeftOuter, vec![l.clone()]),
        (JoinKind::RightOuter, vec![r.clone()]),
        (JoinKind::FullOuter, vec![]),
        (JoinKind::LeftSemi, vec![l.clone()]),
        (JoinKind::LeftAnti, vec![l]),
        (JoinKind::RightSemi, vec![r.clone()]),
        (JoinKind::RightAnti, vec![r]),
    ] {
        let condition = (kind != JoinKind::Cross).then_some(condition);
        let columns: Vec<_> = match kind {
            JoinKind::LeftSemi | JoinKind::LeftAnti => vec![1, 2],
            JoinKind::RightSemi | JoinKind::RightAnti => vec![3, 4],
            _ => vec![1, 2, 3, 4],
        }
        .into_iter()
        .map(|id| output(id, "c"))
        .collect();
        for op in [
            Operator::LogicalJoin(LogicalJoinOp {
                naa_author: None,
                join_type: kind,
                condition,
            }),
            Operator::PhysicalNestLoopJoin(crate::optimizer::operator::PhysicalNestLoopJoinOp {
                join_type: kind,
                condition,
            }),
        ] {
            let join = memo.new_group(MExpr {
                id: memo.next_expr_id(),
                op,
                children: vec![left, right],
            });
            let props = derive_for_group(&memo, join, columns.clone(), Statistics::default());
            assert_eq!(classes(&props), expected, "{kind:?}");
        }
    }
}

#[test]
fn a_cte_consumer_maps_its_producers_equalities_by_position() {
    let mut memo = Memo::new();
    let producer = scan_group(&mut memo, 1, "a");
    let mut props = LogicalProperties::new(vec![output(1, "a"), output(2, "b")], 10.);
    props
        .equivalence_classes
        .merge_pair(ColumnId(1), ColumnId(2));
    memo.groups[producer].logical_props = Some(props);
    memo.cte_produce_groups.insert(5, producer);
    let columns = vec![output(11, "b"), output(12, "c"), output(13, "a")];
    let consumer = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalCTEConsume(crate::optimizer::operator::CTEConsumeOp {
            cte_id: 5,
            alias: "x".into(),
            output_columns: columns.clone(),
            producer_column_ids: vec![ColumnId(2), ColumnId(3), ColumnId(1)],
        }),
        children: vec![],
    });
    let props = derive_for_group(&memo, consumer, columns, Statistics::default());
    assert_eq!(classes(&props), vec![vec![11, 13]]);
}
