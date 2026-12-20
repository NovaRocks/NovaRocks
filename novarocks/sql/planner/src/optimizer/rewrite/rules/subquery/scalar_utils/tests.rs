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

//! Check how the internal aggregate layout identifies COUNT results.

use super::*;
use crate::optimizer::operator::{AggregateOutputLayout, LogicalAggregateOp};

fn output_column(column_id: ColumnId, name: &str) -> OutputColumn {
    OutputColumn {
        column_id,
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

        is_internal: false,
    }
}

#[test]
fn is_count_aggregate_result_uses_layout_when_group_key_is_hidden() {
    let mut arena = ScalarArena::new();
    let group_id = ColumnId::new_for_test(1);
    let count_id = ColumnId::new_for_test(2);
    let group = arena.intern(
        ScalarNode::ColumnRef(group_id),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    );
    let aggregate = OptExpr::new(
        Operator::LogicalAggregate(LogicalAggregateOp::single(
            vec![group],
            vec![ScalarAggregateSpec {
                output_column_id: count_id,
                name: "count".to_string(),
                distinct: false,
                source: crate::binding::AggregateArgumentSource::uncertified(
                    vec![],
                    vec![],
                    crate::functions::test_resolved_aggregate("count", &[], false),
                ),
            }],
            AggregateOutputLayout::new(
                vec![output_column(group_id, "k")],
                vec![output_column(count_id, "count(1)")],
            ),
            vec![output_column(count_id, "count(1)")],
        )),
        vec![],
    );

    assert!(is_count_aggregate_result(&aggregate, &arena, count_id));
}

#[test]
fn opt_output_columns_widens_outer_join_nullable_side() {
    let arena = ScalarArena::new();
    let left_col = output_column(ColumnId::new_for_test(1), "l");
    let right_col = output_column(ColumnId::new_for_test(2), "r");
    let left = OptExpr::new(
        Operator::LogicalValues(crate::optimizer::operator::ValuesOp {
            columns: vec![left_col.clone()],
            rows: vec![],
        }),
        vec![],
    );
    let right = OptExpr::new(
        Operator::LogicalValues(crate::optimizer::operator::ValuesOp {
            columns: vec![right_col.clone()],
            rows: vec![],
        }),
        vec![],
    );

    let left_outer = opt_output_columns(
        &join(left.clone(), right.clone(), JoinKind::LeftOuter, None),
        &arena,
    )
    .expect("left outer output columns");
    assert!(!left_outer[0].value_type.nullable());
    assert!(left_outer[1].value_type.nullable());

    let right_outer = opt_output_columns(
        &join(left.clone(), right.clone(), JoinKind::RightOuter, None),
        &arena,
    )
    .expect("right outer output columns");
    assert!(right_outer[0].value_type.nullable());
    assert!(!right_outer[1].value_type.nullable());

    let full_outer = opt_output_columns(&join(left, right, JoinKind::FullOuter, None), &arena)
        .expect("full outer output columns");
    assert!(full_outer[0].value_type.nullable());
    assert!(full_outer[1].value_type.nullable());
}
struct CheckControl {
    checks: std::sync::Mutex<Vec<u32>>,
    fail_check: Option<usize>,
    fail_after_work: Option<u64>,
    reason: novarocks_scalar_types::CompileControlError,
}
impl novarocks_scalar_types::PureCompileControl for CheckControl {
    fn checkpoint(
        &self,
        _: novarocks_scalar_types::CompilePhase,
        units: u32,
    ) -> Result<(), novarocks_scalar_types::CompileControlError> {
        assert!(units <= novarocks_scalar_types::MAX_UNOBSERVED_COMPILE_WORK);
        let mut checks = self.checks.lock().unwrap();
        checks.push(units);
        let work: u64 = checks.iter().map(|units| u64::from(*units)).sum();
        if self.fail_check == Some(checks.len())
            || self.fail_after_work.is_some_and(|limit| work >= limit)
        {
            return Err(self.reason.clone());
        }
        Ok(())
    }
}
fn checked_control(
    fail_check: Option<usize>,
    fail_after_work: Option<u64>,
    reason: novarocks_scalar_types::CompileControlError,
) -> CheckControl {
    CheckControl {
        checks: Default::default(),
        fail_check,
        fail_after_work,
        reason,
    }
}
fn assert_original_control(
    error: crate::compiler::SqlCompileError,
    reason: novarocks_scalar_types::CompileControlError,
) {
    match reason {
        novarocks_scalar_types::CompileControlError::Source(source) => {
            assert_eq!(error.source_failure(), Some(&source));
        }
        novarocks_scalar_types::CompileControlError::Cancelled => {
            assert!(matches!(error, crate::compiler::SqlCompileError::Cancelled))
        }
        novarocks_scalar_types::CompileControlError::DeadlineExceeded => assert!(matches!(
            error,
            crate::compiler::SqlCompileError::DeadlineExceeded
        )),
        novarocks_scalar_types::CompileControlError::ResourceExhausted => assert!(matches!(
            error,
            crate::compiler::SqlCompileError::ResourceExhausted
        )),
    }
}
#[test]
fn observed_projection_interning_keeps_original_control_at_entry_interior_and_tail() {
    use novarocks_scalar_types::CompileControlError as Reason;
    let columns: Vec<_> = (1..=320)
        .map(|id| output_column(ColumnId::new_for_test(id), &format!("c{id}")))
        .collect();
    let left = OptExpr::new(
        Operator::LogicalValues(crate::optimizer::operator::ValuesOp {
            columns,
            rows: vec![],
        }),
        vec![],
    );
    let baseline = checked_control(None, None, Reason::Cancelled);
    assert_eq!(
        left_project_items(&left, &mut ScalarArena::new(), &baseline)
            .unwrap()
            .len(),
        320
    );
    let check_count = baseline.checks.lock().unwrap().len();
    assert!(
        baseline
            .checks
            .lock()
            .unwrap()
            .iter()
            .map(|units| u64::from(*units))
            .sum::<u64>()
            > 256
    );
    for reason in [
        Reason::Cancelled,
        Reason::DeadlineExceeded,
        Reason::ResourceExhausted,
    ] {
        for (check, work) in [
            (Some(1), None),
            (None, Some(256)),
            (Some(check_count), None),
        ] {
            let control = checked_control(check, work, reason.clone());
            let error = left_project_items(&left, &mut ScalarArena::new(), &control).unwrap_err();
            assert_original_control(error, reason.clone());
        }
    }
}
#[test]
fn observed_recursive_remap_preserves_full_json_domain_and_first_none_short_circuit() {
    use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};
    let json = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        false,
        ValueLogicalType::Json,
    )
    .unwrap();
    let mut arena = ScalarArena::new();
    let source = arena.intern(
        ScalarNode::ColumnRef(ColumnId::new_for_test(1)),
        json.clone(),
    );
    let replacement = arena.intern(
        ScalarNode::ColumnRef(ColumnId::new_for_test(2)),
        json.clone(),
    );
    let nested = arena.intern(ScalarNode::Nested(source), json.clone());
    let control = crate::optimizer::rewrite::context::unbounded_rewrite_test_control();
    let rebuilt = replace_column_ref(
        &mut arena,
        nested,
        ColumnId::new_for_test(1),
        replacement,
        control,
    )
    .unwrap();
    assert_eq!(arena.value_type(rebuilt), &json);
    assert!(matches!(arena.node(rebuilt),ScalarNode::Nested(id) if *id==replacement));
    let condition = arena.intern(
        ScalarNode::Literal(crate::optimizer::scalar::HashableLiteral(
            crate::common::LiteralValue::Bool(true),
        )),
        FunctionValueType::new(DataType::Boolean, false),
    );
    let pair = arena.intern(
        ScalarNode::Case {
            ieee_float_equality: false,
            operand: None,
            when_then: vec![(condition, source)],
            else_expr: Some(replacement),
        },
        json,
    );
    let mut calls = 0;
    let rejected = remap_column_refs(
        &mut arena,
        pair,
        &mut |_, _| {
            calls += 1;
            Ok(None)
        },
        control,
    )
    .unwrap();
    assert!(rejected.is_none());
    assert_eq!(calls, 1);
    for reason in [
        novarocks_scalar_types::CompileControlError::Cancelled,
        novarocks_scalar_types::CompileControlError::DeadlineExceeded,
        novarocks_scalar_types::CompileControlError::ResourceExhausted,
    ] {
        let error = remap_column_refs(
            &mut arena,
            pair,
            &mut |_, _| Err(reason.clone().into()),
            control,
        )
        .unwrap_err();
        assert_original_control(error, reason);
    }
}
