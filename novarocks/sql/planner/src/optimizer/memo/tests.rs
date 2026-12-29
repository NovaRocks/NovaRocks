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

//! Observe the private membership of memo groups: which expressions a group
//! accepts, where they land, and the ids they receive.

use super::*;
use crate::common::JoinKind;
use crate::optimizer::operator::LogicalJoinOp;
use crate::optimizer::operator::{AggregateOutputLayout, ScalarAggregateSpec};
use crate::optimizer::operator::{LimitOp, LogicalAggregateOp, ValuesOp};
use crate::optimizer::scalar::{ScalarId, ScalarNode, SortKey};
use crate::optimizer::stats_input::OptimizerStatsInput;
use crate::optimizer::test_optimizer_control;
use arrow::datatypes::DataType;
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, FunctionValueType, PureCompileControl, ValueLogicalType,
};
use std::collections::HashSet;
use std::sync::atomic::{AtomicU32, Ordering};

fn work() -> CompileCheckpoints<'static> {
    CompileCheckpoints::try_new(test_optimizer_control(), CompilePhase::Validate).unwrap()
}

fn add(memo: &mut Memo, group: GroupId, op: Operator, children: Vec<GroupId>) -> bool {
    memo.add_expr_to_group(group, NewExpr { op, children }, &mut work())
        .unwrap()
}

fn values_group(memo: &mut Memo) -> GroupId {
    memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: vec![],
        }),
        children: vec![],
    })
}

fn column_ref(memo: &mut Memo, id: u32) -> ScalarId {
    memo.scalars.intern(
        ScalarNode::ColumnRef(ColumnId::new_for_test(id)),
        FunctionValueType::new(DataType::Boolean, false),
    )
}

fn join(condition: Option<ScalarId>) -> Operator {
    Operator::LogicalJoin(LogicalJoinOp {
        output_columns: None,
        naa_author: None,
        join_type: JoinKind::Inner,
        condition,
    })
}

fn join_group(memo: &mut Memo, op: Operator, children: Vec<GroupId>) -> GroupId {
    memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op,
        children,
    })
}

#[test]
fn a_group_registers_an_equal_expression_once() {
    let mut memo = Memo::new();
    let (a, b) = (values_group(&mut memo), values_group(&mut memo));
    let first = column_ref(&mut memo, 1);
    let second = column_ref(&mut memo, 2);
    let group = join_group(&mut memo, join(Some(first)), vec![a, b]);

    assert!(!add(&mut memo, group, join(Some(first)), vec![a, b]));
    assert!(add(&mut memo, group, join(Some(first)), vec![b, a]));
    assert!(add(&mut memo, group, join(Some(second)), vec![a, b]));
    assert!(add(&mut memo, group, join(None), vec![a, b]));
    for (op, children) in [
        (join(Some(first)), vec![b, a]),
        (join(Some(second)), vec![a, b]),
        (join(None), vec![a, b]),
    ] {
        assert!(!add(&mut memo, group, op, children));
    }
    assert_eq!(memo.groups[group].logical_exprs.len(), 4);
}

#[test]
fn logical_and_physical_lists_are_deduplicated_separately() {
    let mut memo = Memo::new();
    let child = values_group(&mut memo);
    let limit = LimitOp {
        requires_order: false,
        limit: Some(1),
        offset: None,
        with_ties: false,
    };
    let group = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalLimit(limit.clone()),
        children: vec![child],
    });

    assert!(add(
        &mut memo,
        group,
        Operator::PhysicalLimit(limit.clone()),
        vec![child]
    ));
    assert!(!add(
        &mut memo,
        group,
        Operator::PhysicalLimit(limit.clone()),
        vec![child]
    ));
    assert!(!add(
        &mut memo,
        group,
        Operator::LogicalLimit(limit),
        vec![child]
    ));
    assert_eq!(memo.groups[group].logical_exprs.len(), 1);
    assert_eq!(memo.groups[group].physical_exprs.len(), 1);
}

#[test]
fn equal_expressions_in_different_groups_are_independent() {
    let mut memo = Memo::new();
    let (a, b) = (values_group(&mut memo), values_group(&mut memo));
    let condition = column_ref(&mut memo, 1);
    let holder = join_group(&mut memo, join(Some(condition)), vec![a, b]);
    let other = join_group(&mut memo, join(None), vec![a, b]);

    assert!(add(&mut memo, other, join(Some(condition)), vec![a, b]));
    assert!(!add(&mut memo, other, join(Some(condition)), vec![a, b]));
    assert_eq!(memo.groups[holder].logical_exprs.len(), 1);
    assert_eq!(memo.groups[other].logical_exprs.len(), 2);
}

#[test]
fn a_join_is_found_by_its_children_and_condition() {
    let mut memo = Memo::new();
    let (a, b) = (values_group(&mut memo), values_group(&mut memo));
    let condition = column_ref(&mut memo, 1);
    let group = join_group(&mut memo, join(None), vec![a, b]);
    assert!(add(&mut memo, group, join(Some(condition)), vec![a, b]));

    let mut work = work();
    let mut find = |op: Operator, children: &[GroupId]| {
        memo.find_expr(group, &op, children, &mut work).unwrap()
    };
    assert_eq!(find(join(Some(condition)), &[a, b]), Some(1));
    assert_eq!(find(join(None), &[a, b]), Some(0));
    assert_eq!(find(join(Some(condition)), &[b, a]), None);
}

#[test]
fn expression_ids_never_repeat() {
    let mut memo = Memo::new();
    let mut taken = vec![memo.next_expr_id(), memo.next_expr_id()];
    let (a, b) = (values_group(&mut memo), values_group(&mut memo));
    let group = join_group(&mut memo, join(None), vec![a, b]);
    assert!(add(&mut memo, group, join(None), vec![b, a]));
    assert!(!add(&mut memo, group, join(None), vec![b, a]));
    let condition = column_ref(&mut memo, 1);
    assert!(add(&mut memo, group, join(Some(condition)), vec![a, b]));

    taken.extend(
        memo.groups
            .iter()
            .flat_map(|group| &group.logical_exprs)
            .map(|expr| expr.id),
    );
    taken.push(memo.next_expr_id());
    let distinct: HashSet<_> = taken.iter().copied().collect();
    assert_eq!(distinct.len(), taken.len());
}

/// The receipt of one construction is not part of the plan: a rewrite applied
/// again in the next exploration round has to find its earlier result.
#[test]
fn a_reauthored_aggregate_equals_its_first_construction() {
    let catalog = sql_catalog![Aggregate];
    let control = test_optimizer_control();
    let mut memo = Memo::new();
    let child = values_group(&mut memo);
    let arguments = [column_ref(&mut memo, 1), column_ref(&mut memo, 2)];
    let aggregate = |memo: &Memo, argument: ScalarId, order_by: Vec<SortKey>| {
        let binding = crate::optimizer::scalar::resolve_aggregate_binding(
            catalog,
            &memo.scalars,
            "count",
            &[argument],
            &[],
            false,
            novarocks_scalar_types::DecimalOverflowPolicy::ReportError,
            control,
        )
        .unwrap();
        let output = OutputColumn {
            column_id: ColumnId::new_for_test(9),
            name: "n".into(),
            value_type: crate::functions::aggregate_result_type(&binding).clone(),
            is_internal: false,
        };
        Operator::LogicalAggregate(LogicalAggregateOp::single(
            vec![],
            vec![ScalarAggregateSpec {
                output_column_id: output.column_id,
                name: "count".into(),
                distinct: false,
                source: crate::binding::AggregateArgumentSource::logical_update(
                    vec![argument],
                    order_by,
                    binding,
                ),
            }],
            AggregateOutputLayout::new(vec![], vec![output.clone()]),
            vec![output],
        ))
    };
    let op = aggregate(&memo, arguments[0], vec![]);
    let group = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op,
        children: vec![child],
    });

    let again = aggregate(&memo, arguments[0], vec![]);
    assert!(!add(&mut memo, group, again, vec![child]));
    let other_argument = aggregate(&memo, arguments[1], vec![]);
    assert!(add(&mut memo, group, other_argument, vec![child]));
}

/// JSON grouping replaces an aggregate in place. A lookup made before that
/// must not leave the group remembering the replaced children.
#[test]
fn json_grouping_leaves_only_the_rewritten_expression_visible_to_dedup() {
    let control = test_optimizer_control();
    let stats = OptimizerStatsInput::from_test_table_statistics(&HashMap::new());
    let mut memo = Memo::new();
    memo.function_catalog = Some(sql_catalog![Json, Aggregate, Collection].snapshot());
    let json = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Json,
    )
    .unwrap();
    let input = OutputColumn {
        column_id: memo.factory.create(None, "j".into(), json.clone()),
        name: "j".into(),
        value_type: json.clone(),
        is_internal: false,
    };
    let child = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: vec![input.clone()],
        }),
        children: vec![],
    });
    let key = memo
        .scalars
        .intern(ScalarNode::ColumnRef(input.column_id), json);
    let original = Operator::LogicalAggregate(LogicalAggregateOp::single(
        vec![key],
        vec![],
        AggregateOutputLayout::new(vec![input.clone()], vec![]),
        vec![input],
    ));
    let group = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: original.clone(),
        children: vec![child],
    });
    crate::optimizer::stats::derive_group_statistics(&mut memo, &stats, control).unwrap();
    assert_eq!(
        memo.find_expr(group, &original, &[child], &mut work())
            .unwrap(),
        Some(0)
    );

    crate::optimizer::cascades_rules::json_grouping::prepare_json_grouping(
        &mut memo, &stats, control,
    )
    .unwrap();

    let rewritten = memo.groups[group].logical_exprs[0].clone();
    assert!(matches!(rewritten.op, Operator::LogicalProject(_)));
    assert_ne!(rewritten.children, vec![child]);
    assert!(!add(&mut memo, group, rewritten.op, rewritten.children));
    assert!(add(&mut memo, group, original, vec![child]));
    assert_eq!(memo.groups[group].logical_exprs.len(), 2);
}

/// Fails the first checkpoint that reports work, which is where a lookup is
/// inside its own loop.
struct FailOnWork {
    error: CompileControlError,
    observed: AtomicU32,
}

impl PureCompileControl for FailOnWork {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        self.observed.fetch_add(units, Ordering::Relaxed);
        if units == 0 {
            Ok(())
        } else {
            Err(self.error.clone())
        }
    }
}

#[test]
fn dedup_observes_control_and_leaves_the_group_unchanged_on_failure() {
    for error in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let mut memo = Memo::new();
        let (a, b) = (values_group(&mut memo), values_group(&mut memo));
        let group = join_group(&mut memo, join(None), vec![a, b]);
        for id in 0..320 {
            let condition = column_ref(&mut memo, id);
            memo.push_alternative(
                group,
                MExpr {
                    id: memo.next_expr_id(),
                    op: join(Some(condition)),
                    children: vec![a, b],
                },
            );
        }
        let control = FailOnWork {
            error: error.clone(),
            observed: AtomicU32::new(0),
        };
        let mut observed = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
        let commuted = NewExpr {
            op: join(None),
            children: vec![b, a],
        };
        assert_eq!(
            memo.add_expr_to_group(group, commuted, &mut observed),
            Err(SqlCompileError::from(error))
        );
        assert_eq!(control.observed.load(Ordering::Relaxed), 256);
        assert_eq!(memo.groups[group].logical_exprs.len(), 321);

        // The interrupted lookup resumes where it stopped.
        assert!(add(&mut memo, group, join(None), vec![b, a]));
        assert!(!add(&mut memo, group, join(None), vec![b, a]));
        assert!(!add(&mut memo, group, join(None), vec![a, b]));
    }
}
