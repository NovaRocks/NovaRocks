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
use crate::analysis::{BinOp, ExprKind, JoinKind, OutputColumn, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::cascades_rules::join_commutativity::JoinCommutativity;
use crate::optimizer::memo::{LogicalProperties, MExpr, Memo};
use crate::optimizer::operator::{LogicalJoinOp, ScanOp};
use crate::optimizer::scalar::ScalarId;
use crate::planner::table::TableDef;
use novarocks_scalar_types::OperatorFunction;

use crate::planner::optimizer_bridge::scalar::{intern_typed, materialize};
use arrow::datatypes::{DataType, Field};
use std::sync::Arc;

fn test_col_id(name: &str) -> ColumnId {
    match name {
        "a_id" => ColumnId::new_for_test(10),
        "a_name" => ColumnId::new_for_test(11),
        "a_arr" => ColumnId::new_for_test(12),
        "b_id" => ColumnId::new_for_test(20),
        "b_arr" => ColumnId::new_for_test(21),
        "b_value" => ColumnId::new_for_test(22),
        _ => ColumnId::new_for_test(100),
    }
}

fn col(name: &str) -> TypedExpr {
    col_typed(name, DataType::Int32)
}

fn col_typed(name: &str, data_type: DataType) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: test_col_id(name),
            qualifier: None,
            column: name.into(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(data_type, false),
    }
}

fn list_type(item_type: DataType) -> DataType {
    DataType::List(Arc::new(Field::new("item", item_type, true)))
}

/// Create a scan group whose logical_props report the given output columns.
fn mk_scan_group(memo: &mut Memo, col_names: &[&str]) -> usize {
    let columns: Vec<_> = col_names
        .iter()
        .map(|name| (*name, DataType::Int32))
        .collect();
    mk_connector_scan_group(memo, &columns)
}

fn mk_connector_scan_group(memo: &mut Memo, columns: &[(&str, DataType)]) -> usize {
    let output_columns: Vec<OutputColumn> = columns
        .iter()
        .map(|(name, data_type)| OutputColumn {
            column_id: test_col_id(name),
            name: (*name).into(),
            value_type: novarocks_scalar_types::FunctionValueType::new(data_type.clone(), false),
            is_internal: false,
        })
        .collect();
    let scan_mexpr = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalScan(ScanOp {
            database: "db".into(),
            table: TableDef {
                name: "t".into(),
                columns: vec![],
                iceberg_row_lineage_metadata_columns: vec![],
                source: crate::compiler::mv_rewrite::test_scan_source(
                    crate::planner::table::SqlScanKind::ConnectorRead,
                ),
            },
            alias: None,
            stats_ref: None,
            columns: output_columns.clone(),
            predicates: vec![],
            required_columns: None,
            mv_rewritten_from: None,
        }),
        children: vec![],
    };
    let gid = memo.new_group(scan_mexpr);
    // Inject logical_props so side ownership can be derived from ColumnId.
    memo.groups[gid].logical_props = Some(LogicalProperties::new(output_columns, 100.0));
    gid
}

/// Build `left op right` as a TypedExpr.
fn bin(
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

fn logical_join_expr(
    memo: &mut Memo,
    join_type: JoinKind,
    condition: TypedExpr,
    children: Vec<GroupId>,
) -> MExpr {
    let id = memo.next_expr_id();
    let condition = Some(
        intern_typed(
            &mut memo.scalars,
            &condition,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap(),
    );
    MExpr {
        id,
        op: Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type,
            condition,
        }),
        children,
    }
}

fn mat(memo: &Memo, expr: ScalarId) -> TypedExpr {
    materialize(
        &memo.scalars,
        expr,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap()
}

fn assert_col_id(expr: &TypedExpr, expected: ColumnId, message: &str) {
    match &expr.kind {
        ExprKind::ColumnRef { column_id, .. } => assert_eq!(*column_id, expected, "{message}"),
        other => panic!("expected ColumnRef for {message}, got {:?}", other),
    }
}

/// The full demotion path: a same-side eq pair must land in other_condition
/// while an orientable pair lands (correctly oriented) in eq_conditions.
#[test]
fn demoted_single_side_pair_ends_in_other_condition() {
    let mut memo = Memo::new();

    // Left side: columns [a_id, a_name].  Right side: column [b_id].
    let left_group = mk_scan_group(&mut memo, &["a_id", "a_name"]);
    let right_group = mk_scan_group(&mut memo, &["b_id"]);

    // Condition: (a_id = b_id) AND (a_id = a_name)
    //   • First pair  (a_id, b_id)  — orientable (a_id left, b_id right).
    //   • Second pair (a_id, a_name) — same-side (both left) → must demote.
    let first_eq = bin(col("a_id"), BinOp::Eq, col("b_id"));
    let second_eq = bin(col("a_id"), BinOp::Eq, col("a_name"));
    let condition = bin(first_eq, crate::common::BooleanOp::And, second_eq);

    let join_mexpr = logical_join_expr(
        &mut memo,
        JoinKind::Inner,
        condition,
        vec![left_group, right_group],
    );

    let rule = JoinToHashJoin;
    let alternatives = rule
        .apply(
            &join_mexpr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert_eq!(alternatives.len(), 1);

    let alt = &alternatives[0];
    let Operator::PhysicalHashJoin(phys) = &alt.op else {
        panic!("expected PhysicalHashJoin, got {:?}", alt.op);
    };

    // ── eq_conditions: exactly one pair, (a_id, b_id) ──────────────────
    assert_eq!(
        phys.condition.keys().len(),
        1,
        "expected 1 eq pair in eq_conditions, got {:?}",
        phys.condition.keys()
    );
    let eq = &phys.condition.keys()[0];
    assert!(
        !eq.null_safe,
        "regular equality should not be marked null-safe"
    );
    let lhs = mat(&memo, eq.left);
    let rhs = mat(&memo, eq.right);
    assert_col_id(
        &lhs,
        test_col_id("a_id"),
        "left side of eq_condition should be a_id",
    );
    assert_col_id(
        &rhs,
        test_col_id("b_id"),
        "right side of eq_condition should be b_id",
    );

    // ── other_condition: the demoted (a_id = a_name) pair ───────────────
    let other = phys
        .condition
        .residual()
        .as_ref()
        .expect("demoted same-side pair must appear in other_condition");
    let other = mat(&memo, *other);
    let Some((BinOp::Eq, [left, right])) = crate::common::binary_operator::typed_comparison(&other)
    else {
        panic!("expected the bound equality in the residual");
    };
    let (ExprKind::ColumnRef { column_id: l, .. }, ExprKind::ColumnRef { column_id: r, .. }) =
        (&left.kind, &right.kind)
    else {
        panic!("expected both original column references");
    };
    let a_id = test_col_id("a_id");
    let a_name = test_col_id("a_name");
    assert!((*l == a_id && *r == a_name) || (*l == a_name && *r == a_id));
}

#[test]
fn null_safe_join_pair_stays_hash_join_key() {
    let mut memo = Memo::new();
    let left_group = mk_scan_group(&mut memo, &["a_id"]);
    let right_group = mk_scan_group(&mut memo, &["b_id"]);

    let condition = bin(col("a_id"), BinOp::EqForNull, col("b_id"));
    let join_mexpr = logical_join_expr(
        &mut memo,
        JoinKind::Inner,
        condition,
        vec![left_group, right_group],
    );

    let rule = JoinToHashJoin;
    let alternatives = rule
        .apply(
            &join_mexpr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(alternatives.len(), 1);
    let Operator::PhysicalHashJoin(phys) = &alternatives[0].op else {
        panic!("expected PhysicalHashJoin, got {:?}", alternatives[0].op);
    };
    assert_eq!(phys.condition.keys().len(), 1);
    assert!(
        phys.condition.keys()[0].null_safe,
        "<=> hash join key must retain null-safe semantics"
    );
    assert!(
        phys.condition.residual().is_none(),
        "<=> should not be left as a residual-only predicate"
    );
}

#[test]
fn mixed_integer_eq_pair_preserves_the_selected_conversion_for_distribution() {
    let mut memo = Memo::new();
    let left_group = mk_connector_scan_group(&mut memo, &[("a_id", DataType::Int64)]);
    let right_group = mk_scan_group(&mut memo, &["b_id"]);

    let condition = bin(
        col_typed("a_id", DataType::Int64),
        BinOp::Eq,
        col_typed("b_id", DataType::Int32),
    );
    let join_mexpr = logical_join_expr(
        &mut memo,
        JoinKind::Inner,
        condition,
        vec![left_group, right_group],
    );

    let alternatives = JoinToHashJoin
        .apply(
            &join_mexpr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(
        alternatives.len(),
        1,
        "mixed integer equality should remain hash-joinable"
    );
    let Operator::PhysicalHashJoin(phys) = &alternatives[0].op else {
        panic!("expected PhysicalHashJoin, got {:?}", alternatives[0].op);
    };
    assert_eq!(phys.condition.keys().len(), 1);
    let left_key = mat(&memo, phys.condition.keys()[0].left);
    let right_key = mat(&memo, phys.condition.keys()[0].right);
    assert_eq!(left_key.value_type.data_type().clone(), DataType::Int64);
    assert_eq!(right_key.value_type.data_type().clone(), DataType::Int64);
    assert_col_id(&left_key, test_col_id("a_id"), "original BIGINT side");
    let ExprKind::Cast { expr: source, .. } = &right_key.kind else {
        panic!("hash key must keep the analyzer's INTEGER to BIGINT conversion");
    };
    assert_eq!(source.value_type.data_type(), &DataType::Int32);
    assert_col_id(source, test_col_id("b_id"), "original INTEGER side");
    let distribution = phys.derive_required_alternatives(
        &memo.scalars,
        &crate::optimizer::property::PhysicalPropertySet::any(),
        2,
    );
    use crate::optimizer::derive::PropertyAlternativeKind::{BroadcastJoin, SingletonJoin};
    assert_eq!(
        distribution
            .iter()
            .map(|item| &item.kind)
            .collect::<Vec<_>>(),
        [&BroadcastJoin, &SingletonJoin]
    );
    assert!(
        phys.condition.residual().is_none(),
        "compatible scalar equality should not be demoted"
    );
}

#[test]
fn structural_array_pair_has_no_hash_join_alternative() {
    for comparison in [BinOp::Eq, BinOp::EqForNull] {
        assert_structural_array_pair_has_no_hash_join_alternative(comparison);
    }
}

fn assert_structural_array_pair_has_no_hash_join_alternative(comparison: BinOp) {
    let mut memo = Memo::new();
    let array_type = list_type(DataType::Int64);
    let left_group = mk_connector_scan_group(&mut memo, &[("a_arr", array_type.clone())]);
    let right_group = mk_connector_scan_group(&mut memo, &[("b_arr", array_type.clone())]);
    let condition = bin(
        col_typed("a_arr", array_type.clone()),
        comparison,
        col_typed("b_arr", array_type),
    );
    let join_mexpr = logical_join_expr(
        &mut memo,
        JoinKind::Inner,
        condition,
        vec![left_group, right_group],
    );

    let hash_alternatives = JoinToHashJoin
        .apply(
            &join_mexpr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert!(
        hash_alternatives.is_empty(),
        "structural equality must not become a raw hash key"
    );

    let nested_alternatives = JoinToNestLoop
        .apply(
            &join_mexpr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(
        nested_alternatives.len(),
        1,
        "nested loop must remain available for complex-only equality"
    );
    assert!(matches!(
        nested_alternatives[0].op,
        Operator::PhysicalNestLoopJoin(_)
    ));
}

#[test]
fn complex_pair_demotes_when_scalar_hash_key_remains() {
    for comparison in [BinOp::Eq, BinOp::EqForNull] {
        assert_complex_pair_demotes_when_scalar_hash_key_remains(comparison);
    }
}

fn assert_complex_pair_demotes_when_scalar_hash_key_remains(comparison: BinOp) {
    let mut memo = Memo::new();
    let left_group = mk_scan_group(&mut memo, &["a_id", "a_arr"]);
    let right_group = mk_scan_group(&mut memo, &["b_id", "b_arr"]);
    let scalar_eq = bin(col("a_id"), BinOp::Eq, col("b_id"));
    use novarocks_functions::{FunctionArgument, FunctionBindingRequest};
    use novarocks_scalar_types::OperatorFunction;

    // Composite comparison is authored by the installed operator. The raw
    // binary comparison primitive does not support this value domain.
    let operands = [
        col_typed("a_arr", list_type(DataType::Utf8)),
        col_typed("b_arr", list_type(DataType::Utf8)),
    ];
    let control = crate::optimizer::test_optimizer_control();
    let arguments = operands.each_ref().map(|operand| FunctionArgument::Value {
        value_type: operand.value_type.clone(),
        constant: None,
    });
    let operator = match comparison {
        BinOp::Eq => OperatorFunction::Equal,
        BinOp::EqForNull => OperatorFunction::Identical,
        _ => unreachable!(),
    };
    let resolved = sql_catalog![Value]
        .resolve_scalar_operator_binding(
            operator,
            FunctionBindingRequest {
                arguments: &arguments,
                logical_argument_count: arguments.len(),
                expected_result_type: None,
            },
            control,
        )
        .unwrap();
    let complex_eq = crate::common::binary_operator::typed_call(
        crate::binding::SqlFunctionBinding::from_test(
            resolved,
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        ),
        operands.into(),
    );
    let condition = bin(scalar_eq, crate::common::BooleanOp::And, complex_eq);
    let join_mexpr = logical_join_expr(
        &mut memo,
        JoinKind::Inner,
        condition,
        vec![left_group, right_group],
    );

    let alternatives = JoinToHashJoin
        .apply(
            &join_mexpr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(alternatives.len(), 1);
    let Operator::PhysicalHashJoin(phys) = &alternatives[0].op else {
        panic!("expected PhysicalHashJoin, got {:?}", alternatives[0].op);
    };
    assert_eq!(
        phys.condition.keys().len(),
        1,
        "only the scalar equality should remain as a hash key"
    );
    let left_key = mat(&memo, phys.condition.keys()[0].left);
    assert_col_id(&left_key, test_col_id("a_id"), "scalar hash key on left");
    assert!(
        phys.condition.residual().is_some(),
        "complex equality must survive as a residual predicate"
    );
}

#[test]
fn join_to_hash_join_emits_one_property_driven_hash_join() {
    let mut memo = Memo::new();
    let left_group = mk_scan_group(&mut memo, &["a_id"]);
    let right_group = mk_scan_group(&mut memo, &["b_id"]);
    let condition = bin(col("a_id"), BinOp::Eq, col("b_id"));
    let expr = logical_join_expr(
        &mut memo,
        JoinKind::Inner,
        condition,
        vec![left_group, right_group],
    );
    let rule = JoinToHashJoin;
    let alternatives = rule
        .apply(
            &expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert_eq!(alternatives.len(), 1);
    let Operator::PhysicalHashJoin(phys) = &alternatives[0].op else {
        panic!("expected PhysicalHashJoin, got {:?}", alternatives[0].op);
    };
    assert!(matches!(phys.distribution, JoinDistribution::Unknown));
}

fn bind_call(name: &str, args: Vec<TypedExpr>) -> TypedExpr {
    let resolved = crate::analysis::select_scalar_function(
        sql_catalog![Numeric, Value],
        name,
        &args,
        crate::constant::test_constant_policy(),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let novarocks_functions::FunctionResultType::Scalar(value_type) =
        &resolved.selected.result_type
    else {
        panic!("scalar test function");
    };
    TypedExpr {
        value_type: value_type.clone(),
        kind: ExprKind::FunctionCall {
            volatility: resolved.semantics.volatility,
            binding: crate::binding::SqlFunctionBinding::from_test(
                resolved,
                novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            ),
            name: name.into(),
            args: args.into(),
            distinct: false,
        },
    }
}

fn int(value: i64) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(crate::analysis::LiteralValue::Int(value)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
    }
}

fn checked_divide(left: TypedExpr, right: TypedExpr) -> TypedExpr {
    bin(left, BinOp::Div, right)
}

#[test]
fn ordinary_equalities_become_hash_keys_in_original_order() {
    let mut memo = Memo::new();
    let left_group = mk_scan_group(&mut memo, &["a_id", "a_name"]);
    let right_group = mk_scan_group(&mut memo, &["b_id"]);
    let divide = checked_divide(int(12), col("a_name"));
    let checked = bin(divide, BinOp::Eq, col("b_id"));
    let first_key = bin(col("a_id"), BinOp::Eq, col("b_id"));
    let later_key = bin(col("a_name"), BinOp::Eq, col("b_id"));
    let total_residual = bin(col("a_id"), BinOp::Gt, int(0));
    let join = logical_join_expr(
        &mut memo,
        JoinKind::Inner,
        bin(
            bin(
                total_residual.clone(),
                crate::common::BooleanOp::And,
                first_key.clone(),
            ),
            crate::common::BooleanOp::And,
            bin(
                checked.clone(),
                crate::common::BooleanOp::And,
                later_key.clone(),
            ),
        ),
        vec![left_group, right_group],
    );
    let control = crate::optimizer::test_optimizer_control();
    let expected = [total_residual, checked.clone(), later_key]
        .map(|part| intern_typed(&mut memo.scalars, &part, control).unwrap());
    assert!(!memo.scalars.effects(expected[0]).may_fail());
    let checked_effects = memo.scalars.effects(expected[1]);
    assert!(checked_effects.is_deterministic());
    assert!(checked_effects.expression.may_raise_row_error);
    assert!(!checked_effects.expression.may_raise_invocation_data);
    let alt = JoinToHashJoin.apply(&join, &mut memo, control).unwrap();
    let [
        NewExpr {
            op: Operator::PhysicalHashJoin(hash),
            ..
        },
    ] = alt.as_slice()
    else {
        panic!("expected the cross-side hash keys");
    };
    let keys = hash.condition.keys();
    assert_eq!(keys.len(), 3);
    assert!(keys[0].facts.runtime_filter_eligible);
    assert!(!keys[1].facts.runtime_filter_eligible);
    assert!(keys[1].facts.private_left.is_some());
    assert_eq!(keys[1].facts.private_right, None);
    assert!(keys[2].facts.runtime_filter_eligible);
    let mut actual = Vec::new();
    scalar_expr::split_conjuncts(
        &memo.scalars,
        *hash
            .condition
            .residual()
            .as_ref()
            .expect("ordered residual"),
        &mut actual,
    );
    assert_eq!(actual, [expected[0]]);
    assert!(
        JoinToNestLoop
            .apply(&join, &mut memo, control)
            .unwrap()
            .is_empty()
    );

    let bad_first = logical_join_expr(
        &mut memo,
        JoinKind::Inner,
        bin(checked, crate::common::BooleanOp::And, first_key),
        vec![left_group, right_group],
    );
    let alternative = JoinToHashJoin
        .apply(&bad_first, &mut memo, control)
        .unwrap();
    let Operator::PhysicalHashJoin(hash) = &alternative[0].op else {
        panic!("expected hash join")
    };
    assert_eq!(hash.condition.keys().len(), 2);
    assert!(!hash.condition.keys()[0].facts.runtime_filter_eligible);
    assert!(hash.condition.residual().is_none());

    memo.hash_join_enabled = false;
    assert_original_nested_loop_condition(&join, &mut memo);
}

fn assert_original_nested_loop_condition(join: &MExpr, memo: &mut Memo) {
    let alt = JoinToNestLoop
        .apply(join, memo, crate::optimizer::test_optimizer_control())
        .unwrap();
    let [
        NewExpr {
            op: Operator::PhysicalNestLoopJoin(nlj),
            ..
        },
    ] = alt.as_slice()
    else {
        panic!("expected the original nested loop condition");
    };
    let Operator::LogicalJoin(original) = &join.op else {
        unreachable!()
    };
    assert_eq!(nlj.condition, original.condition);
}

#[test]
fn join_commutativity_preserves_required_pair_evaluation_order() {
    let mut memo = Memo::new();
    let left = mk_scan_group(&mut memo, &["a_id"]);
    let right = mk_scan_group(&mut memo, &["b_id"]);
    let control = crate::optimizer::test_optimizer_control();
    let equality = bin(col("a_id"), BinOp::Eq, col("b_id"));
    let safe = logical_join_expr(
        &mut memo,
        JoinKind::Inner,
        equality.clone(),
        vec![left, right],
    );
    let alternatives = JoinCommutativity.apply(&safe, &mut memo, control).unwrap();
    let [commuted] = alternatives.as_slice() else {
        panic!("a total equality can commute");
    };
    assert_eq!(commuted.children, [right, left]);

    let divide = checked_divide(int(12), col("a_id"));
    let checked = bin(divide, BinOp::Gt, int(3));
    let checked_id = intern_typed(&mut memo.scalars, &checked, control).unwrap();
    let checked_effects = memo.scalars.effects(checked_id);
    assert!(checked_effects.may_fail());
    assert!(checked_effects.expression.may_raise_row_error);
    let join = logical_join_expr(
        &mut memo,
        JoinKind::Inner,
        bin(checked, crate::common::BooleanOp::And, equality),
        vec![left, right],
    );
    assert!(
        JoinCommutativity
            .apply(&join, &mut memo, control)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn independent_rand_occurrences_remain_in_the_pair_residual() {
    let mut memo = Memo::new();
    let left = mk_scan_group(&mut memo, &["a_id"]);
    let right = mk_scan_group(&mut memo, &["b_id"]);
    let random = bind_call("rand", Vec::new());
    let bound = TypedExpr {
        kind: ExprKind::Literal(crate::analysis::LiteralValue::Float(0.5)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Float64, false),
    };
    let random_filter = bin(random, BinOp::Lt, bound);
    let equality = bin(col("a_id"), BinOp::Eq, col("b_id"));
    let condition = bin(
        random_filter.clone(),
        crate::common::BooleanOp::And,
        bin(equality, crate::common::BooleanOp::And, random_filter),
    );
    let expr = logical_join_expr(&mut memo, JoinKind::Inner, condition, vec![left, right]);
    let control = crate::optimizer::test_optimizer_control();
    let Operator::LogicalJoin(original) = &expr.op else {
        unreachable!()
    };
    let original_condition = original.condition.unwrap();
    assert!(
        memo.scalars
            .effects(original_condition)
            .expression
            .observable_effects
            .rng_sampling,
        "use a genuinely installed RNG overload"
    );
    let alternative = JoinToHashJoin.apply(&expr, &mut memo, control).unwrap();
    let Operator::PhysicalHashJoin(hash) = &alternative[0].op else {
        panic!("expected hash join")
    };
    assert_eq!(hash.condition.keys().len(), 1);
    let mut residual = Vec::new();
    scalar_expr::split_conjuncts(
        &memo.scalars,
        hash.condition.residual().unwrap(),
        &mut residual,
    );
    assert!(
        JoinCommutativity
            .apply(&expr, &mut memo, control)
            .unwrap()
            .is_empty()
    );
    let mut parts = Vec::new();
    scalar_expr::split_conjuncts(&memo.scalars, original_condition, &mut parts);
    assert_eq!(parts.len(), 3);
    assert_eq!(residual, [parts[0], parts[2]]);
    assert_eq!(
        parts[0], parts[2],
        "interning must not elide either occurrence"
    );
}

#[test]
fn only_ordinary_equal_lifts_a_fallible_operand_before_pairing() {
    use crate::optimizer::derive::PropertyAlternativeKind;
    use crate::optimizer::property::PhysicalPropertySet;
    let control = crate::optimizer::test_optimizer_control();
    for kind in [
        JoinKind::Inner,
        JoinKind::LeftOuter,
        JoinKind::RightOuter,
        JoinKind::FullOuter,
    ] {
        for checked_first in [false, true] {
            for op in [BinOp::Eq, BinOp::EqForNull] {
                let mut memo = Memo::new();
                let left = mk_scan_group(&mut memo, &["a_id", "a_name"]);
                let right = mk_scan_group(&mut memo, &["b_id", "b_value"]);
                let direct = bin(col("a_id"), BinOp::Eq, col("b_id"));
                let computed = checked_divide(int(12), col("a_name"));
                let checked = bin(col("b_value"), op, computed.clone());
                let checked_id = intern_typed(&mut memo.scalars, &checked, control).unwrap();
                let (first, second) = if checked_first {
                    (checked, direct)
                } else {
                    (direct, checked)
                };
                let join = logical_join_expr(
                    &mut memo,
                    kind,
                    bin(first, crate::common::BooleanOp::And, second),
                    vec![left, right],
                );
                assert!(
                    JoinToNestLoop
                        .apply(&join, &mut memo, control)
                        .unwrap()
                        .is_empty()
                );
                assert_eq!(
                    memo.groups.len(),
                    2,
                    "candidate probing cannot install projects"
                );
                let result = JoinToHashJoin.apply(&join, &mut memo, control).unwrap();
                let Operator::PhysicalHashJoin(hash) = &result[0].op else {
                    panic!("expected hash join")
                };
                let keys = hash.condition.keys();
                if op == BinOp::EqForNull {
                    assert_eq!(keys.len(), 1);
                    assert_eq!(*hash.condition.residual(), Some(checked_id));
                    assert_eq!(result[0].children, [left, right]);
                    continue;
                }
                assert_eq!(keys.len(), 2);
                assert!(hash.condition.residual().is_none());
                let index = usize::from(!checked_first);
                let key = &keys[index];
                assert!(!key.facts.runtime_filter_eligible);
                assert!(keys[1 - index].facts.runtime_filter_eligible);
                let private = key.facts.private_left.expect("projected left key");
                assert_eq!(key.facts.private_right, None);
                assert_col_id(&mat(&memo, key.left), private, "private division");
                assert_col_id(
                    &mat(&memo, key.right),
                    test_col_id("b_value"),
                    "visible right key",
                );
                assert_eq!(result[0].children[1], right);
                let projected = &memo.groups[result[0].children[0]].physical_exprs[0];
                assert_eq!(projected.children, [left]);
                let Operator::PhysicalProject(project) = &projected.op else {
                    panic!("expected one input projection")
                };
                assert_eq!(project.items.len(), 3);
                assert_eq!(project.items[2].output_column_id, private);
                assert_eq!(
                    memo.scalars.value_type(project.items[2].expr),
                    &computed.value_type
                );
                assert!(memo.scalars.effects(project.items[2].expr).may_fail());
                let alternatives = hash.derive_required_alternatives(
                    &memo.scalars,
                    &PhysicalPropertySet::any(),
                    2,
                );
                let shuffle = alternatives
                    .iter()
                    .find(|alt| alt.kind == PropertyAlternativeKind::ShuffleJoin)
                    .expect("complete shuffle");
                for (side, expected) in [(0, private), (1, test_col_id("b_value"))] {
                    let cols = shuffle.child_props[side].distribution.hash_cols().unwrap();
                    assert_eq!(cols.len(), 2);
                    assert_eq!(cols[index], expected);
                }
            }
        }
    }
}

#[test]
fn subquery_float_equality_keeps_the_original_safe_operand_requirement() {
    use crate::common::binary_operator::TestOperator;
    let control = crate::optimizer::test_optimizer_control();
    for checked in [false, true] {
        let mut memo = Memo::new();
        let left = mk_connector_scan_group(
            &mut memo,
            &[("a_id", DataType::Float64), ("a_name", DataType::Int32)],
        );
        let right = mk_connector_scan_group(&mut memo, &[("b_id", DataType::Float64)]);
        let operand = if checked {
            TypedExpr {
                kind: ExprKind::Cast {
                    expr: novarocks_sql_parser::ast::AstBox::new(checked_divide(
                        int(12),
                        col("a_name"),
                    )),
                    target: DataType::Float64,
                    cast_mode: Some(novarocks_scalar_types::TrinoCastMode::Explicit),
                    decimal_overflow_policy:
                        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
                },
                value_type: novarocks_scalar_types::FunctionValueType::new(
                    DataType::Float64,
                    false,
                ),
            }
        } else {
            col_typed("a_id", DataType::Float64)
        };
        let condition = bin(
            operand,
            TestOperator::Call(OperatorFunction::SubqueryFloatEqual),
            col_typed("b_id", DataType::Float64),
        );
        let expr = logical_join_expr(&mut memo, JoinKind::Inner, condition, vec![left, right]);
        let alternatives = JoinToHashJoin.apply(&expr, &mut memo, control).unwrap();
        if checked {
            assert!(alternatives.is_empty());
            assert_original_nested_loop_condition(&expr, &mut memo);
        } else {
            let Operator::PhysicalHashJoin(hash) = &alternatives[0].op else {
                panic!("expected safe float key")
            };
            assert_eq!(
                hash.condition.keys()[0].match_relation,
                JoinKeyMatch::Grouping
            );
        }
    }
}

#[test]
fn repeated_checked_keys_keep_distinct_private_columns_and_complete_positions() {
    let mut memo = Memo::new();
    let left = mk_scan_group(&mut memo, &["a_id", "a_name"]);
    let right = mk_scan_group(&mut memo, &["b_id"]);
    let direct = bin(col("a_id"), BinOp::Eq, col("b_id"));
    let checked = bin(
        checked_divide(int(12), col("a_name")),
        BinOp::Eq,
        col("b_id"),
    );
    let and = crate::common::BooleanOp::And;
    let expr = logical_join_expr(
        &mut memo,
        JoinKind::FullOuter,
        bin(direct, and, bin(checked.clone(), and, checked)),
        vec![left, right],
    );
    let result = JoinToHashJoin
        .apply(&expr, &mut memo, crate::optimizer::test_optimizer_control())
        .unwrap();
    let Operator::PhysicalHashJoin(hash) = &result[0].op else {
        panic!("expected hash join")
    };
    let keys = hash.condition.keys();
    assert_ne!(
        keys[1].facts.private_left.unwrap(),
        keys[2].facts.private_left.unwrap()
    );
    let alternatives = hash.derive_required_alternatives(
        &memo.scalars,
        &crate::optimizer::property::PhysicalPropertySet::any(),
        2,
    );
    assert_eq!(
        alternatives[0].child_props[1]
            .distribution
            .hash_cols()
            .unwrap(),
        &[test_col_id("b_id"); 3]
    );
}

#[test]
fn fallible_single_side_filter_stays_on_the_original_pairs() {
    let control = crate::optimizer::test_optimizer_control();
    for include_second_key in [false, true] {
        let mut memo = Memo::new();
        let left = mk_scan_group(&mut memo, &["a_id", "a_name"]);
        let right = mk_scan_group(&mut memo, &["b_id", "b_value"]);
        let checked = bin(checked_divide(int(12), col("a_name")), BinOp::Eq, int(1));
        let checked_id = intern_typed(&mut memo.scalars, &checked, control).unwrap();
        assert!(memo.scalars.effects(checked_id).may_fail());
        let mut condition = bin(
            bin(col("a_id"), BinOp::Eq, col("b_id")),
            crate::common::BooleanOp::And,
            checked,
        );
        if include_second_key {
            condition = bin(
                condition,
                crate::common::BooleanOp::And,
                bin(col("a_name"), BinOp::Eq, col("b_value")),
            );
        }
        let join = logical_join_expr(&mut memo, JoinKind::Inner, condition, vec![left, right]);
        let result = JoinToHashJoin.apply(&join, &mut memo, control).unwrap();
        let Operator::PhysicalHashJoin(hash) = &result[0].op else {
            panic!("expected hash join");
        };
        assert_eq!(
            hash.condition.keys().len(),
            1 + usize::from(include_second_key)
        );
        assert_eq!(*hash.condition.residual(), Some(checked_id));
        assert_eq!(result[0].children, [left, right]);
    }
}

#[test]
fn private_build_key_only_passes_its_source_for_another_consumer() {
    use crate::optimizer::cost::CostOptions;
    use crate::optimizer::derive::PropertyAlternativeKind;
    use crate::optimizer::property::PhysicalPropertySet;
    use crate::optimizer::search::SearchContext;
    use crate::optimizer::statistics::GroundedRows;
    use crate::optimizer::stats_input::OptimizerStatsInput;
    let control = crate::optimizer::test_optimizer_control();
    for (kind, publish, residual, missing) in [
        (JoinKind::Inner, false, false, false),
        (JoinKind::Inner, true, false, false),
        (JoinKind::Inner, false, true, false),
        (JoinKind::Inner, false, false, true),
        (JoinKind::LeftSemi, false, false, false),
    ] {
        let mut memo = Memo::new();
        let left = mk_scan_group(&mut memo, &["a_id", "a_name"]);
        let right = mk_scan_group(&mut memo, &["b_id", "b_value"]);
        let probe = memo.groups[left].logical_props.as_mut().unwrap();
        probe.row_count = 1_000_000.;
        probe.grounded_rows = GroundedRows::Known(probe.row_count);
        let build = memo.groups[right].logical_props.as_mut().unwrap();
        if missing {
            build.grounded_rows = GroundedRows::MissingBase;
        }
        let outputs = if publish {
            vec![build.output_columns[1].clone()]
        } else if kind == JoinKind::LeftSemi {
            memo.groups[left]
                .logical_props
                .as_ref()
                .unwrap()
                .output_columns
                .clone()
        } else {
            vec![]
        };
        let direct = bin(col("a_id"), BinOp::Eq, col("b_id"));
        let checked = bin(
            col("a_name"),
            BinOp::Eq,
            checked_divide(int(12), col("b_value")),
        );
        let mut predicate = bin(direct, crate::common::BooleanOp::And, checked);
        if residual {
            predicate = bin(
                predicate,
                crate::common::BooleanOp::And,
                bin(col("b_value"), BinOp::Gt, col("a_id")),
            );
        }
        let mut join = logical_join_expr(&mut memo, kind, predicate, vec![left, right]);
        let Operator::LogicalJoin(logical) = &mut join.op else {
            unreachable!()
        };
        logical.output_columns = (kind == JoinKind::Inner).then(|| outputs.clone().into());
        let result = JoinToHashJoin
            .apply(&join, &mut memo, control)
            .unwrap()
            .remove(0);
        let Operator::PhysicalHashJoin(hash) = &result.op else {
            unreachable!()
        };
        let keys = hash.condition.keys();
        assert_eq!(keys.len(), 2);
        assert_eq!(hash.condition.residual().is_some(), residual);
        let private = keys[1].facts.private_right.unwrap();
        let direct = test_col_id("b_id");
        let source = test_col_id("b_value");
        assert_col_id(&mat(&memo, keys[0].right), direct, "direct build key");
        assert_col_id(&mat(&memo, keys[1].right), private, "private build key");
        let projected = result.children[1];
        let project = &memo.groups[projected].physical_exprs[0];
        assert_eq!(project.children, [right]);
        let Operator::PhysicalProject(op) = &project.op else {
            unreachable!()
        };
        let key_expr = op.items.last().unwrap().expr;
        assert!(memo.scalars.effects(key_expr).may_fail());
        assert_eq!(
            scalar_expr::collect_column_ids(&memo.scalars, key_expr),
            HashSet::from([source])
        );
        let expected = if publish || residual {
            vec![direct, source, private]
        } else {
            vec![direct, private]
        };
        assert_eq!(
            op.items
                .iter()
                .map(|item| item.output_column_id)
                .collect::<Vec<_>>(),
            expected
        );
        let stats = memo.groups[projected]
            .logical_props
            .as_ref()
            .unwrap()
            .statistics();
        assert_eq!(stats.row_layout, expected);
        assert_eq!(stats.column_statistics.len(), expected.len());
        assert_eq!(
            stats.column_statistics.contains_key(&source),
            publish || residual
        );
        assert_eq!(stats.grounded_rows.value(), (!missing).then_some(100.));
        let narrow = stats.compute_size_for_columns(&[direct, private]);
        assert_eq!(stats.compute_size() > narrow, publish || residual);
        for group in [left, right] {
            let mut input = memo.groups[group].logical_exprs[0].clone();
            let Operator::LogicalScan(scan) = input.op else {
                unreachable!()
            };
            input.op = Operator::PhysicalScan(scan);
            memo.groups[group].physical_exprs.push(input);
        }
        let root = memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: result.op,
            children: result.children,
        });
        memo.groups[root].logical_props = Some(LogicalProperties::new(outputs, 100.));
        let options = CostOptions {
            join_max_broadcast_table_size_bytes: narrow as u64,
            ..Default::default()
        };
        let fanout = options.backend_factor;
        let mut ctx = SearchContext::new_with_options_for_test(
            OptimizerStatsInput::from_test_table_statistics(&Default::default()),
            options,
        );
        let any = PhysicalPropertySet::any();
        ctx.optimize_group(&memo, root, &any).unwrap();
        let winner = &ctx.winners[&(root, any)];
        let broadcast = !publish && !residual && !missing;
        assert_eq!(
            winner.alt_kind,
            if broadcast {
                PropertyAlternativeKind::BroadcastJoin
            } else {
                PropertyAlternativeKind::ShuffleJoin
            }
        );
        assert_eq!(winner.operator_broadcast_decision.is_some(), broadcast);
        if let Some(decision) = &winner.operator_broadcast_decision {
            assert_eq!(decision.grounded_bytes, Some(narrow));
        }
        let child = &ctx.winners[&(projected, winner.child_props[1].clone())];
        let [exchange] = child.enforcers.as_slice() else {
            panic!("expected one distribution enforcer")
        };
        assert_eq!(
            exchange.cost_estimate.network_cost,
            stats.compute_size() * if broadcast { fanout } else { 1. }
        );
    }
}

fn hash_forms(result: &[NewExpr]) -> Vec<(HashJoinBuildSide, &PhysicalHashJoinOp, &[GroupId])> {
    result
        .iter()
        .map(|form| {
            let Operator::PhysicalHashJoin(hash) = &form.op else {
                panic!("expected hash join, got {:?}", form.op);
            };
            (hash.build_side, hash, form.children.as_slice())
        })
        .collect()
}

#[test]
fn preserving_joins_offer_both_builds_over_one_pair_of_inputs() {
    use HashJoinBuildSide::{Left, Right};
    let control = crate::optimizer::test_optimizer_control();
    for (kind, sides) in [
        (JoinKind::Inner, &[Right][..]),
        (JoinKind::FullOuter, &[Right]),
        (JoinKind::LeftOuter, &[Right, Left]),
        (JoinKind::LeftSemi, &[Right, Left]),
        (JoinKind::LeftAnti, &[Right, Left]),
        (JoinKind::RightOuter, &[Left, Right]),
        (JoinKind::RightSemi, &[Left, Right]),
        (JoinKind::RightAnti, &[Left, Right]),
    ] {
        for enabled in [true, false] {
            let mut memo = Memo::new();
            memo.hash_join_build_side_choice = enabled;
            let left = mk_scan_group(&mut memo, &["a_id", "a_name"]);
            let right = mk_scan_group(&mut memo, &["b_id", "b_value"]);
            // The second key is projected below the join. The residual reads
            // both sides in one order and may itself fail.
            let and = crate::common::BooleanOp::And;
            let condition = bin(
                bin(
                    bin(col("a_id"), BinOp::Eq, col("b_id")),
                    and,
                    bin(
                        checked_divide(int(12), col("a_name")),
                        BinOp::Eq,
                        col("b_value"),
                    ),
                ),
                and,
                bin(
                    checked_divide(col("a_id"), col("b_value")),
                    BinOp::Gt,
                    col("a_name"),
                ),
            );
            let join = logical_join_expr(&mut memo, kind, condition, vec![left, right]);
            let groups = memo.groups.len();
            let result = JoinToHashJoin.apply(&join, &mut memo, control).unwrap();
            // Both forms share the one projection of the left input.
            assert_eq!(memo.groups.len(), groups + 1, "{kind:?}");
            let forms = hash_forms(&result);
            let expected = if enabled { sides } else { &sides[..1] };
            assert_eq!(
                forms.iter().map(|form| form.0).collect::<Vec<_>>(),
                expected,
                "{kind:?}"
            );
            let (_, first, children) = &forms[0];
            assert!(first.condition.residual().is_some());
            assert_eq!(first.condition.keys().len(), 2);
            for (_, form, inputs) in &forms {
                assert_eq!(inputs, children);
                assert_eq!(form.join_type, kind);
                assert_eq!(form.condition.residual(), first.condition.residual());
                for (key, original) in form.condition.keys().iter().zip(first.condition.keys()) {
                    assert_eq!((key.left, key.right), (original.left, original.right));
                }
            }
            assert!(
                JoinToNestLoop
                    .apply(&join, &mut memo, control)
                    .unwrap()
                    .is_empty()
            );
        }
    }
}

#[test]
fn a_volatile_condition_keeps_the_default_build_of_a_preserving_join() {
    let control = crate::optimizer::test_optimizer_control();
    for kind in [JoinKind::LeftSemi, JoinKind::RightAnti, JoinKind::LeftOuter] {
        let mut memo = Memo::new();
        let left = mk_scan_group(&mut memo, &["a_id"]);
        let right = mk_scan_group(&mut memo, &["b_id"]);
        let bound = TypedExpr {
            kind: ExprKind::Literal(crate::analysis::LiteralValue::Float(0.5)),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Float64, false),
        };
        let condition = bin(
            bin(col("a_id"), BinOp::Eq, col("b_id")),
            crate::common::BooleanOp::And,
            bin(bind_call("rand", Vec::new()), BinOp::Lt, bound),
        );
        let join = logical_join_expr(&mut memo, kind, condition, vec![left, right]);
        let result = JoinToHashJoin.apply(&join, &mut memo, control).unwrap();
        let forms = hash_forms(&result);
        assert_eq!(forms.len(), 1, "{kind:?}");
        assert_eq!(
            Some(forms[0].0),
            crate::optimizer::operator::default_hash_join_build_side(kind)
        );
    }
}
