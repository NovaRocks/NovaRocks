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

use super::super::super::fixtures::{column, stats, values};
use super::super::*;
use super::fixtures::finish_for_test;
use crate::analysis::ProjectItem;
use crate::planner::payload::PlanProjectNode;

fn selected_result_label_fixture() -> PhysicalPlanNode {
    use arrow::array::{Array, Int64Array};
    use novarocks_constant_types::ConstantPool;
    use std::sync::Arc;
    let ty = novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false);
    let pool = ConstantPool::try_new(
        Arc::new(ty.try_to_field("source.label").unwrap()),
        ty.clone(),
        Int64Array::from(vec![991_337, 7, 881_229]).to_data(),
        crate::constant::test_constant_policy(),
        CompilePhase::Validate,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    let selected = TypedExpr {
        kind: ExprKind::Constant(pool.value(1).unwrap()),
        value_type: ty,
    };
    PhysicalPlanNode {
        kind: PhysicalPlanKind::Project(PlanProjectNode {
            items: vec![ProjectItem {
                expr: selected,
                output_name: "actual_alias".into(),
                output_column_id: ColumnId::new_for_test(801),
            }],
            output_qualifier: None,
        }),
        children: vec![values(vec![], vec![vec![]])],
        output_columns: vec![column(801, "actual_alias", DataType::Int64, false)],
        stats: stats(),
        probe_runtime_filters: vec![],
    }
}

#[test]
fn content_apply_uses_the_actual_common_root_nullability() {
    let control = crate::compiler::SqlCompileControl::unbounded();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::LowerProgram).unwrap();
    let required = ValueType::new(DataType::Int64, false);
    let optional = required.with_nullable(true).unwrap();
    assert_eq!(
        content_apply_value_type(&required, &optional, &required, &mut work).unwrap(),
        Some(optional)
    );
    assert_eq!(
        content_apply_value_type(&required, &required, &required, &mut work).unwrap(),
        Some(required)
    );
}

#[test]
fn content_apply_keeps_exact_layout_and_nested_nullability() {
    let control = crate::compiler::SqlCompileControl::unbounded();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::LowerProgram).unwrap();
    let row = |nullable| {
        ValueType::new(
            DataType::Struct(arrow::datatypes::Fields::from(vec![
                arrow::datatypes::Field::new("nested", DataType::Int64, nullable),
            ])),
            false,
        )
    };
    let required = row(false);
    for mismatched in [row(true), ValueType::new(DataType::Int64, false)] {
        assert_eq!(
            content_apply_value_type(&required, &required, &mismatched, &mut work).unwrap(),
            None
        );
    }
}

#[test]
fn result_labels_preserve_selected_source_and_statement_alias() {
    let source = selected_result_label_fixture();
    let plan = finish_for_test(&source).unwrap();
    let field = &plan.result_port().unwrap().fields[0];
    assert_eq!(field.name.as_ref(), "7");
    assert_eq!(field.alias.as_deref(), Some("actual_alias"));
    let PhysicalPlanKind::Project(project) = &source.kind else {
        unreachable!()
    };
    let ExprKind::Constant(original) = &project.items[0].expr.kind else {
        unreachable!()
    };
    let fragment = plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let selected = fragment
        .nodes()
        .values()
        .filter_map(|node| node.expressions.as_ref())
        .flat_map(|unit| unit.definitions())
        .find_map(|definition| {
            if let ContractExprKind::Constant(reference) = &definition.kind {
                let control = crate::compiler::SqlCompileControl::unbounded();
                let mut work =
                    CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
                let selected = plan
                    .constants()
                    .resolve_observed(*reference, &definition.ty, &mut work)
                    .unwrap();
                work.finish().unwrap();
                Some(selected)
            } else {
                None
            }
        })
        .unwrap();
    assert_eq!(
        selected.pool().backing_identity(),
        original.pool().backing_identity()
    );
    assert_eq!(selected.ordinal(), original.ordinal());
}

#[test]
fn binary_result_labels_keep_selected_display_and_original_statement_alias() {
    use arrow::array::{Array, BinaryArray};
    use novarocks_constant_types::ConstantPool;
    use std::sync::Arc;
    for (selected, expected) in [
        (None, "NULL"),
        (Some(b"".as_slice()), "X''"),
        (Some([0x00, 0xab, 0xff].as_slice()), "X'00ABFF'"),
    ] {
        let ty = novarocks_scalar_types::FunctionValueType::new(DataType::Binary, true);
        let pool = ConstantPool::try_new(
            Arc::new(ty.try_to_field("connector.binary").unwrap()),
            ty.clone(),
            BinaryArray::from(vec![Some(b"poison.unselected".as_slice()), selected]).to_data(),
            crate::constant::test_constant_policy(),
            CompilePhase::Validate,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
        let mut source = selected_result_label_fixture();
        let PhysicalPlanKind::Project(project) = &mut source.kind else {
            unreachable!()
        };
        project.items[0].expr = TypedExpr {
            kind: ExprKind::Constant(pool.value(1).unwrap()),
            value_type: ty,
        };
        project.items[0].output_name = "to_binary('', 'hex')".into();
        source.output_columns = vec![column(801, "to_binary('', 'hex')", DataType::Binary, true)];
        let plan = finish_for_test(&source).unwrap();
        let field = &plan.result_port().unwrap().fields[0];
        assert_eq!(field.name.as_ref(), expected);
        assert_eq!(field.alias.as_deref(), Some("to_binary('', 'hex')"));
        let fragment = plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
        let reference = fragment
            .nodes()
            .values()
            .filter_map(|node| node.expressions.as_ref())
            .flat_map(|unit| unit.definitions())
            .find_map(|definition| {
                if let ContractExprKind::Constant(reference) = &definition.kind {
                    Some((*reference, definition.ty.clone()))
                } else {
                    None
                }
            })
            .unwrap();
        let control = crate::compiler::SqlCompileControl::unbounded();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
        let actual = plan
            .constants()
            .resolve_observed(reference.0, &reference.1, &mut work)
            .unwrap();
        work.finish().unwrap();
        assert_eq!(actual.ordinal(), 1);
        assert_eq!(actual.pool().backing_identity(), pool.backing_identity());
    }
}

#[test]
fn result_labels_preserve_original_control_at_every_callback() {
    #[derive(Default)]
    struct Control {
        trace: std::sync::Mutex<Vec<(CompilePhase, u32)>>,
        refusal: Option<(usize, CompileControlError)>,
    }
    impl PureCompileControl for Control {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            assert!(units <= 256);
            let mut trace = self.trace.lock().unwrap();
            trace.push((phase, units));
            match self.refusal.clone() {
                Some((at, cause)) if trace.len() == at + 1 => Err(cause),
                _ => Ok(()),
            }
        }
    }
    let source = selected_result_label_fixture();
    let plan = finish_for_test(&source).unwrap();
    let field = &plan.result_port().unwrap().fields[0];
    let values = [field.value];
    let types = [field.ty.clone()];
    let display_names = ["actual_alias".into()];
    let accepted = Control::default();
    let labels = result_fields(&source, &values, &types, &display_names, &accepted).unwrap();
    assert_eq!(labels[0].name.as_ref(), "7");
    let expected = accepted.trace.lock().unwrap().clone();
    assert!(expected.len() > 3);
    for at in 0..expected.len() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let refused = Control {
                refusal: Some((at, cause.clone())),
                ..Default::default()
            };
            let result = result_fields(&source, &values, &types, &display_names, &refused);
            assert!(
                matches!(result, Err(ContractLoweringError::Control(actual)) if actual == cause)
            );
            assert_eq!(*refused.trace.lock().unwrap(), expected[..=at]);
        }
    }
}
