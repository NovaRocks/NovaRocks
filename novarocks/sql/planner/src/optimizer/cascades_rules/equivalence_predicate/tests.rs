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

//! Check how literal constraints propagate through join equivalence classes.

use super::*;
use crate::common::{BinOp, LiteralValue};
use crate::optimizer::operator::ScanOp;
use crate::optimizer::scalar::{HashableLiteral, ScalarId, ScalarNode};
use crate::planner::table::TableDef;

use arrow::datatypes::DataType;

fn output(id: u32, name: &str) -> OutputColumn {
    OutputColumn {
        column_id: ColumnId(id),
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

        is_internal: false,
    }
}

fn col(memo: &mut Memo, id: u32) -> ScalarId {
    memo.scalars.intern(
        ScalarNode::ColumnRef(ColumnId(id)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    )
}

fn lit(memo: &mut Memo, value: i64) -> ScalarId {
    memo.scalars.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Int(value))),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    )
}

fn binary(
    memo: &mut Memo,
    op: impl Into<crate::common::binary_operator::TestOperator>,
    left: ScalarId,
    right: ScalarId,
) -> ScalarId {
    memo.scalars.test_intern_operator(
        op,
        left,
        right,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn eq(memo: &mut Memo, left: ScalarId, right: ScalarId) -> ScalarId {
    binary(memo, BinOp::Eq, left, right)
}

fn eq_for_null(memo: &mut Memo, left: ScalarId, right: ScalarId) -> ScalarId {
    binary(memo, BinOp::EqForNull, left, right)
}

fn and(memo: &mut Memo, left: ScalarId, right: ScalarId) -> ScalarId {
    binary(memo, crate::common::BooleanOp::And, left, right)
}

fn eq_cols(memo: &mut Memo, left: u32, right: u32) -> ScalarId {
    let left = col(memo, left);
    let right = col(memo, right);
    eq(memo, left, right)
}

fn null_safe_eq_cols(memo: &mut Memo, left: u32, right: u32) -> ScalarId {
    let left = col(memo, left);
    let right = col(memo, right);
    eq_for_null(memo, left, right)
}

fn eq_col_lit(memo: &mut Memo, column: u32, value: i64) -> ScalarId {
    let column = col(memo, column);
    let value = lit(memo, value);
    eq(memo, column, value)
}

fn join_mexpr(
    memo: &mut Memo,
    join_type: JoinKind,
    condition: ScalarId,
    children: Vec<GroupId>,
) -> MExpr {
    let id = memo.next_expr_id();
    MExpr {
        id,
        op: Operator::LogicalJoin(LogicalJoinOp {
            naa_author: None,
            join_type,
            condition: Some(condition),
        }),
        children,
    }
}

fn scan_group(memo: &mut Memo, id: u32, name: &str) -> GroupId {
    scan_group_with_predicates(memo, id, name, Vec::new())
}

fn scan_group_with_predicates(
    memo: &mut Memo,
    id: u32,
    name: &str,
    predicates: Vec<ScalarId>,
) -> GroupId {
    let id_expr = memo.next_expr_id();
    let group = memo.new_group(MExpr {
        id: id_expr,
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
            predicates,
            required_columns: None,
            mv_rewritten_from: None,
        }),
        children: Vec::new(),
    });
    memo.groups[group].logical_props = Some(LogicalProperties::new(vec![output(id, name)], 10.0));
    group
}

fn inner_join_group(
    memo: &mut Memo,
    left: GroupId,
    right: GroupId,
    condition_id: ScalarId,
    outputs: Vec<OutputColumn>,
) -> GroupId {
    let id = memo.next_expr_id();
    let group = memo.new_group(MExpr {
        id,
        op: Operator::LogicalJoin(LogicalJoinOp {
            naa_author: None,
            join_type: JoinKind::Inner,
            condition: Some(condition_id),
        }),
        children: vec![left, right],
    });
    let mut props = LogicalProperties::new(outputs, 10.0);
    for (left, right) in collect_strict_column_equalities(&memo.scalars, condition_id) {
        props.equivalence_classes.merge_pair(left, right);
    }
    memo.groups[group].logical_props = Some(props);
    group
}

fn memo_with_catalogue() -> Memo {
    let mut memo = Memo::new();
    memo.function_catalog = Some(sql_catalog![Value].snapshot());
    memo
}

#[test]
fn propagates_literal_from_left_to_right() {
    let mut memo = memo_with_catalogue();
    let left = scan_group(&mut memo, 1, "lk");
    let right = scan_group(&mut memo, 2, "rk");
    let join_pair = eq_cols(&mut memo, 1, 2);
    let literal_eq = eq_col_lit(&mut memo, 1, 10);
    let condition = and(&mut memo, join_pair, literal_eq);
    let join = join_mexpr(&mut memo, JoinKind::Inner, condition, vec![left, right]);

    let out = InnerJoinEquivalencePredicateRule
        .apply(
            &join,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(out.len(), 1);
    let new_right = out[0].children[1];
    let filter = memo.groups[new_right]
        .logical_exprs
        .iter()
        .find_map(|expr| match &expr.op {
            Operator::LogicalFilter(filter) => Some(filter),
            _ => None,
        })
        .expect("right child filter");
    assert_eq!(
        collect_literal_equalities(&memo.scalars, filter.predicate).len(),
        1
    );
}

#[test]
fn does_not_propagate_literal_across_null_safe_join_pair() {
    let mut memo = memo_with_catalogue();
    let left = scan_group(&mut memo, 1, "lk");
    let right = scan_group(&mut memo, 2, "rk");
    let null_safe_pair = null_safe_eq_cols(&mut memo, 1, 2);
    let literal_eq = eq_col_lit(&mut memo, 1, 10);
    let condition = and(&mut memo, null_safe_pair, literal_eq);
    let join = join_mexpr(&mut memo, JoinKind::Inner, condition, vec![left, right]);

    assert!(
        InnerJoinEquivalencePredicateRule
            .apply(
                &join,
                &mut memo,
                &crate::compiler::SqlCompileControl::unbounded()
            )
            .unwrap()
            .is_empty(),
        "strict-only pass must not use a null-safe join pair for literal propagation"
    );
}

#[test]
fn does_not_fire_for_left_outer_join() {
    let mut memo = memo_with_catalogue();
    let left = scan_group(&mut memo, 1, "lk");
    let right = scan_group(&mut memo, 2, "rk");
    let join_pair = eq_cols(&mut memo, 1, 2);
    let literal_eq = eq_col_lit(&mut memo, 1, 10);
    let condition = and(&mut memo, join_pair, literal_eq);
    let join = join_mexpr(&mut memo, JoinKind::LeftOuter, condition, vec![left, right]);
    assert!(!InnerJoinEquivalencePredicateRule.matches(&join.op));
    assert!(
        InnerJoinEquivalencePredicateRule
            .apply(
                &join,
                &mut memo,
                &crate::compiler::SqlCompileControl::unbounded()
            )
            .unwrap()
            .is_empty()
    );
}

#[test]
fn does_not_duplicate_existing_target_predicate() {
    let mut memo = memo_with_catalogue();
    let left = scan_group(&mut memo, 1, "lk");
    let right_scan = scan_group(&mut memo, 2, "rk");
    let right_filter_id = memo.next_expr_id();
    let right_filter_predicate = eq_col_lit(&mut memo, 2, 10);
    let right_filter = memo.new_group(MExpr {
        id: right_filter_id,
        op: Operator::LogicalFilter(FilterOp {
            predicate: right_filter_predicate,
        }),
        children: vec![right_scan],
    });
    memo.groups[right_filter].logical_props =
        Some(LogicalProperties::new(vec![output(2, "rk")], 5.0));
    let join_pair = eq_cols(&mut memo, 1, 2);
    let literal_eq = eq_col_lit(&mut memo, 1, 10);
    let condition = and(&mut memo, join_pair, literal_eq);
    let join = join_mexpr(
        &mut memo,
        JoinKind::Inner,
        condition,
        vec![left, right_filter],
    );
    assert!(
        InnerJoinEquivalencePredicateRule
            .apply(
                &join,
                &mut memo,
                &crate::compiler::SqlCompileControl::unbounded()
            )
            .unwrap()
            .is_empty()
    );
}

#[test]
fn does_not_duplicate_literal_already_present_below_inner_join_side() {
    let mut memo = memo_with_catalogue();
    let left_a_predicate = eq_col_lit(&mut memo, 1, 7);
    let left_a = scan_group_with_predicates(&mut memo, 1, "ak", vec![left_a_predicate]);
    let left_b_predicate = eq_col_lit(&mut memo, 2, 7);
    let left_b = scan_group_with_predicates(&mut memo, 2, "bk", vec![left_b_predicate]);
    let left_join_condition = eq_cols(&mut memo, 1, 2);
    let left_join = inner_join_group(
        &mut memo,
        left_a,
        left_b,
        left_join_condition,
        vec![output(1, "ak"), output(2, "bk")],
    );
    let right_predicate = eq_col_lit(&mut memo, 3, 7);
    let right = scan_group_with_predicates(&mut memo, 3, "ck", vec![right_predicate]);
    let condition = eq_cols(&mut memo, 2, 3);
    let join = join_mexpr(
        &mut memo,
        JoinKind::Inner,
        condition,
        vec![left_join, right],
    );

    assert!(
        InnerJoinEquivalencePredicateRule
            .apply(
                &join,
                &mut memo,
                &crate::compiler::SqlCompileControl::unbounded()
            )
            .unwrap()
            .is_empty()
    );
}

#[test]
fn add_filter_group_propagates_column_statistics() {
    use crate::optimizer::statistics::{ColumnStatistic, Confidence};

    let mut memo = memo_with_catalogue();
    // Build a scan group with non-empty column_statistics in its logical_props.
    let child = scan_group(&mut memo, 1, "a");
    let mut child_props = LogicalProperties::new(vec![output(1, "a")], 100.0);
    child_props.column_statistics.insert(
        ColumnId::new_for_test(1),
        ColumnStatistic {
            min_value: 0.0,
            max_value: 99.0,
            nulls_fraction: 0.0,
            width: crate::optimizer::statistics::ColumnWidth::fixture(4.0),
            ..ColumnStatistic::for_test_with_ndv(50.0, Confidence::Exact)
        },
    );
    memo.groups[child].logical_props = Some(child_props);

    // Call add_filter_group to synthesize a filter group above the scan.
    let predicate = eq_col_lit(&mut memo, 1, 42);
    let filter_group = add_filter_group(
        &mut memo,
        child,
        vec![predicate],
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();

    // The filter group's logical_props must carry the child's column stats.
    let filter_props = memo.groups[filter_group]
        .logical_props
        .as_ref()
        .expect("filter group must have logical_props");
    assert_eq!(filter_props.row_count, 2.);
    assert_eq!(
        filter_props.column_statistics[&ColumnId::new_for_test(1)].trusted_ndv_value(),
        Some(1.)
    );
    assert!(
        !filter_props.column_statistics.is_empty(),
        "column_statistics must not be empty after add_filter_group"
    );
    assert!(
        filter_props
            .column_statistics
            .contains_key(&ColumnId::new_for_test(1)),
        "column_statistics must contain the child column 'a'"
    );
}

fn materialized_text(memo: &mut Memo, values: Vec<&str>, ordinal: u32) -> ScalarId {
    use arrow::array::{Array, StringArray};
    let ty = novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, false);
    let value = novarocks_functions::ConstantPool::try_new(
        std::sync::Arc::new(arrow::datatypes::Field::new(
            "selected",
            DataType::Utf8,
            false,
        )),
        ty.clone(),
        StringArray::from(values).to_data(),
        crate::constant::test_constant_policy(),
        novarocks_scalar_types::CompilePhase::Validate,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap()
    .value(ordinal)
    .unwrap();
    memo.scalars
        .intern_observed(
            ScalarNode::Constant(value),
            ty,
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap()
}

fn text_scan(memo: &mut Memo, id: u32, predicates: Vec<ScalarId>) -> GroupId {
    let group = scan_group_with_predicates(memo, id, "key", predicates);
    let mut column = output(id, "key");
    column.value_type = novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, false);
    let Operator::LogicalScan(scan) = &mut memo.groups[group].logical_exprs[0].op else {
        unreachable!()
    };
    scan.columns = vec![column.clone()];
    memo.groups[group].logical_props = Some(LogicalProperties::new(vec![column], 10.0));
    group
}

fn text_column(memo: &mut Memo, id: u32) -> ScalarId {
    memo.scalars
        .intern_observed(
            ScalarNode::ColumnRef(ColumnId::new_for_test(id)),
            novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, false),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap()
}

#[test]
fn actual_equivalence_rule_deduplicates_selected_cv_and_keeps_first_match_before_syntax_leaf() {
    let mut memo = memo_with_catalogue();
    let value = materialized_text(&mut memo, vec!["unused", "same"], 1);
    let second = materialized_text(&mut memo, vec!["same", "different"], 0);
    let left_column = text_column(&mut memo, 1);
    let right_column = text_column(&mut memo, 2);
    let left_eq = eq(&mut memo, left_column, value);
    let right_eq = eq(&mut memo, right_column, second);
    let pair = eq(&mut memo, left_column, right_column);
    let left = text_scan(&mut memo, 1, vec![left_eq]);
    let right = text_scan(&mut memo, 2, vec![right_eq]);
    let join = join_mexpr(&mut memo, JoinKind::Inner, pair, vec![left, right]);
    let before = memo.scalars.node_count();
    let groups = memo.groups.len();
    assert!(
        InnerJoinEquivalencePredicateRule
            .apply(&join, &mut memo, crate::optimizer::test_optimizer_control())
            .unwrap()
            .is_empty()
    );
    assert_eq!(memo.scalars.node_count(), before);
    assert_eq!(memo.groups.len(), groups);
    // Ordered join matches take precedence over any side collection.
    let syntax = memo.scalars.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::String("same".into()))),
        novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, false),
    );
    assert!(
        !has_literal_equality_in_side(
            &memo,
            right,
            &[(ColumnId::new_for_test(3), value)],
            ColumnId::new_for_test(3),
            syntax,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
    );
    assert!(
        !has_literal_equality_in_side(
            &memo,
            right,
            &[(ColumnId::new_for_test(3), syntax)],
            ColumnId::new_for_test(3),
            value,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
    );
}

#[test]
fn actual_equivalence_cv_comparison_preserves_every_original_control_prefix_without_new_predicates()
{
    use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
    struct Control {
        trace: std::sync::Mutex<Vec<(CompilePhase, u32)>>,
        refuse: Option<usize>,
        cause: CompileControlError,
    }
    impl PureCompileControl for Control {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            let mut trace = self.trace.lock().unwrap();
            trace.push((phase, units));
            if self.refuse == Some(trace.len() - 1) {
                return Err(self.cause.clone());
            }
            Ok(())
        }
    }
    let mut memo = memo_with_catalogue();
    let payload = "x".repeat(320 * 1024);
    let value = materialized_text(&mut memo, vec!["unused", &payload], 1);
    let l = text_column(&mut memo, 1);
    let r = text_column(&mut memo, 2);
    let leq = eq(&mut memo, l, value);
    let req = eq(&mut memo, r, value);
    let pair = eq(&mut memo, l, r);
    let left = text_scan(&mut memo, 1, vec![leq]);
    let right = text_scan(&mut memo, 2, vec![req]);
    let join = join_mexpr(&mut memo, JoinKind::Inner, pair, vec![left, right]);
    let before = memo.scalars.node_count();
    let groups = memo.groups.len();
    let good = Control {
        trace: Default::default(),
        refuse: None,
        cause: CompileControlError::Cancelled,
    };
    assert!(
        InnerJoinEquivalencePredicateRule
            .apply(&join, &mut memo, &good)
            .unwrap()
            .is_empty()
    );
    let trace = good.trace.into_inner().unwrap();
    assert!(trace.iter().any(|(_, units)| *units == 256));
    for index in 0..trace.len() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let control = Control {
                trace: Default::default(),
                refuse: Some(index),
                cause: cause.clone(),
            };
            assert!(
                matches!(InnerJoinEquivalencePredicateRule.apply(&join, &mut memo, &control), Err(error) if error == crate::compiler::SqlCompileError::from(cause))
            );
            assert_eq!(*control.trace.lock().unwrap(), trace[..=index]);
            assert_eq!(memo.scalars.node_count(), before);
            assert_eq!(memo.groups.len(), groups);
        }
    }
}
