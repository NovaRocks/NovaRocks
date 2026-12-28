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

use super::super::super::fixtures::{column, dop, literal_int, stats, values, version};
use super::super::*;
use crate::planner::payload::{PlanTableFunctionNode, WindowExpr};

struct LoweringControl {
    cause: CompileControlError,
    fail_at_entry: bool,
    observations: std::sync::Mutex<Vec<(CompilePhase, u32)>>,
}

impl PureCompileControl for LoweringControl {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        self.observations.lock().unwrap().push((phase, units));
        if self.fail_at_entry || units > 0 {
            Err(self.cause.clone())
        } else {
            Ok(())
        }
    }
}

fn lowering_control_error(
    result: Result<LoweredSqlPhysicalDraft, ContractLoweringError>,
) -> CompileControlError {
    match result {
        Err(ContractLoweringError::Control(error)) => error,
        Err(error) => panic!("expected typed control, got {error:?}"),
        Ok(_) => panic!("control failure must not publish a builder"),
    }
}

#[test]
fn actual_literal_table_and_window_limits_precede_late_lowering_control() {
    let installation = installation![Collection, Window];

    use novarocks_failure_types::{FailureClass, FailureProjection, domain};
    use novarocks_functions::{ConstantError, FunctionArgument, FunctionResultType};
    use std::sync::Mutex;

    #[derive(Default)]
    struct Control {
        trace: Mutex<Vec<(CompilePhase, u32)>>,
        refusal: Option<(usize, CompileControlError)>,
    }
    impl PureCompileControl for Control {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            assert!(units <= 256);
            let mut trace = self.trace.lock().unwrap();
            let at = trace.len();
            if let Some((stop, _)) = self.refusal {
                assert!(at <= stop, "callback after original refusal");
            }
            trace.push((phase, units));
            match self.refusal.clone() {
                Some((stop, cause)) if stop == at => Err(cause),
                _ => Ok(()),
            }
        }
    }
    let catalog = installation.metadata() as &dyn crate::compiler::SqlFunctionCatalog;
    let active = crate::compiler::SqlCompileControl::unbounded();
    let literal = literal_int(7);
    let list_type = ValueType::new(
        DataType::List(Arc::new(arrow::datatypes::Field::new(
            "item",
            DataType::Int64,
            true,
        ))),
        true,
    );
    let resolved = catalog
        .resolve_table_binding(
            "unnest",
            &[FunctionArgument::Value {
                value_type: list_type.clone(),
                constant: None,
            }],
            &active,
        )
        .unwrap();
    let item = column(91, "item", DataType::Int64, true);
    let table = PlanTableFunctionNode {
        function_name: "unnest".into(),
        args: vec![TypedExpr {
            kind: ExprKind::Literal(LiteralValue::Null),
            value_type: list_type,
        }],
        binding: SqlFunctionBinding::from_plan(
            crate::planner::BINDING_AUTHORITY,
            resolved,
            novarocks_scalar_types::DecimalOverflowPolicy::ReportError,
        ),
        output_columns: vec![item.clone()],
        alias: None,
        ordinality: None,
        is_left_join: false,
    };
    let plan = PhysicalPlanNode {
        kind: PhysicalPlanKind::TableFunction(table.clone()),
        children: vec![values(vec![], vec![vec![]])],
        output_columns: vec![item],
        stats: stats(),
        probe_runtime_filters: vec![],
    };
    let resolved = catalog
        .resolve_window_binding(
            "lag",
            &[FunctionArgument::Value {
                value_type: literal.value_type.clone(),
                constant: None,
            }],
            &active,
        )
        .unwrap();
    let window = WindowExpr {
        name: "lag".into(),
        args: vec![literal.clone()],
        distinct: false,
        binding: SqlFunctionBinding::from_plan(
            crate::planner::BINDING_AUTHORITY,
            resolved,
            novarocks_scalar_types::DecimalOverflowPolicy::ReportError,
        ),
        function_order_by: vec![],
        aggregate_binding: None,
        partition_by: vec![],
        order_by: vec![],
        window_frame: None,
        result_type: DataType::Int64,
        output_name: "previous".into(),
        output_column_id: ColumnId::new_for_test(92),
        ignore_nulls: false,
    };
    let fields: Vec<_> = (0..320)
        .map(|at| {
            Arc::new(
                arrow::datatypes::Field::new(format!("component-{at}"), DataType::Int64, true)
                    .with_metadata(std::collections::HashMap::from([(
                        "provider.id".into(),
                        at.to_string(),
                    )])),
            )
        })
        .collect();
    let wide_type = ValueType::new(
        DataType::List(Arc::new(arrow::datatypes::Field::new(
            "item",
            DataType::Struct(
                vec![Arc::new(arrow::datatypes::Field::new(
                    "payload",
                    DataType::Struct(fields.into()),
                    true,
                ))]
                .into(),
            ),
            true,
        ))),
        true,
    );
    let wide_resolved = catalog
        .resolve_table_binding(
            "unnest",
            &[FunctionArgument::Value {
                value_type: wide_type.clone(),
                constant: None,
            }],
            &active,
        )
        .unwrap();
    let FunctionResultType::Relation(results) = &wide_resolved.selected.result_type else {
        panic!("actual UNNEST relation")
    };
    let output_type = results[0].clone();
    let mut wide_output = column(
        93,
        "wide_row",
        output_type.data_type().clone(),
        output_type.nullable(),
    );
    wide_output.value_type = output_type;
    let wide_table = PlanTableFunctionNode {
        function_name: "unnest".into(),
        args: vec![TypedExpr {
            kind: ExprKind::Literal(LiteralValue::Null),
            value_type: wide_type,
        }],
        binding: SqlFunctionBinding::from_plan(
            crate::planner::BINDING_AUTHORITY,
            wide_resolved,
            novarocks_scalar_types::DecimalOverflowPolicy::ReportError,
        ),
        output_columns: vec![wide_output.clone()],
        alias: None,
        ordinality: None,
        is_left_join: false,
    };
    let wide_plan = PhysicalPlanNode {
        kind: PhysicalPlanKind::TableFunction(wide_table),
        children: vec![values(vec![], vec![vec![]])],
        output_columns: vec![wide_output],
        stats: stats(),
        probe_runtime_filters: vec![],
    };
    for which in 0..4 {
        let run = |control: &Control| -> Result<(), ContractLoweringError> {
            let mut policy = crate::constant::test_constant_fixture();
            if which == 3 {
                // Same finite full-type boundary as the original wide
                // table source. This is fresh syntax admission, not CV
                // consumption under a second constructor policy.
                policy.max_type_nodes = 64;
                return match lower_final_physical_plan(
                    &wide_plan,
                    version(),
                    dop(),
                    catalog.snapshot(),
                    installation.clone(),
                    policy.into(),
                    control,
                ) {
                    Err(error) => Err(error),
                    Ok(_) => panic!(
                        "the source limit must refuse before publishing any SQL physical draft"
                    ),
                };
            }
            policy.max_rows = 0;
            let mut visitor = ContractLoweringVisitor::new(
                version(),
                dop(),
                None,
                catalog.snapshot(),
                installation.clone(),
                policy.into(),
                control,
            )?;
            let owner = visitor.fragment_mut().reserve_node_id()?;
            match which {
                0 => visitor
                    .lower_expression(owner, &literal, &BTreeMap::new())
                    .map(|_| ()),
                1 => visitor.lower_table_function(&plan, &table).map(|_| ()),
                2 => visitor
                    .lower_window_call(owner, &window, &BTreeMap::new())
                    .map(|_| ()),
                _ => unreachable!(),
            }
        };
        let baseline = Control::default();
        let original = run(&baseline).unwrap_err();
        let ContractLoweringError::ConstantSource(source @ ConstantError::Limit(_)) = &original
        else {
            panic!("actual lowering path {which} lost its constant source: {original:?}");
        };
        let expected_source = source.clone();
        let expected = source.failure_fact();
        assert_eq!(expected.class(), FailureClass::Resource);
        assert_eq!(expected.reason().domain(), domain::CONSTANT.get());
        assert_eq!(expected.reason().code(), 2);
        // Check the original error-carrier projection with the genuine
        // constructor refusal above. This component test does not claim
        // that checked-CV consumption invokes a constructor again.
        let projected =
            super::super::super::package_semantics::PackageSemanticsError::ConstantSource(
                expected_source.clone(),
            );
        assert_eq!(projected.failure_fact(), expected);
        let trace = baseline.trace.lock().unwrap().clone();
        assert!(!trace.is_empty());
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let late = Control {
                refusal: Some((trace.len(), cause.clone())),
                ..Default::default()
            };
            let actual = run(&late).unwrap_err();
            let ContractLoweringError::ConstantSource(source) = &actual else {
                panic!("late control replaced path {which}'s source: {actual:?}");
            };
            assert_eq!(source, &expected_source);
            assert_eq!(source.failure_fact(), expected);
            assert_eq!(*late.trace.lock().unwrap(), trace);
            let compile = crate::compiler::SqlCompileError::from(actual);
            assert_eq!(compile.source_failure().unwrap().failure_fact(), expected);
            for at in 0..trace.len() {
                let earlier = Control {
                    refusal: Some((at, cause.clone())),
                    ..Default::default()
                };
                assert!(
                    matches!(run(&earlier), Err(ContractLoweringError::Control(actual)) if actual == cause)
                );
                assert_eq!(*earlier.trace.lock().unwrap(), trace[..=at]);
            }
        }
    }
}

#[test]
fn physical_lowering_refuses_control_before_work_and_preserves_outer_categories() {
    let installation = installation![Identity];

    let source = values(
        vec![column(1, "k", DataType::Int64, false)],
        vec![vec![literal_int(7)]],
    );
    for (cause, outer) in [
        (
            CompileControlError::Cancelled,
            crate::compiler::SqlCompileError::Cancelled,
        ),
        (
            CompileControlError::DeadlineExceeded,
            crate::compiler::SqlCompileError::DeadlineExceeded,
        ),
        (
            CompileControlError::ResourceExhausted,
            crate::compiler::SqlCompileError::ResourceExhausted,
        ),
    ] {
        let control = LoweringControl {
            cause: cause.clone(),
            fail_at_entry: true,
            observations: Default::default(),
        };
        let error = lowering_control_error(lower_final_physical_plan(
            &source,
            version(),
            dop(),
            crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
            installation.clone(),
            crate::constant::test_constant_policy(),
            &control,
        ));
        assert_eq!(error, cause);
        assert_eq!(
            *control.observations.lock().unwrap(),
            [(CompilePhase::Validate, 0)]
        );
        assert_eq!(
            crate::compiler::SqlCompileError::from(ContractLoweringError::Control(error)),
            outer
        );
    }
}

#[test]
fn physical_lowering_observes_actual_expression_work_at_256() {
    let installation = installation![Identity];

    struct QuantumControl {
        cause: CompileControlError,
        observations: std::sync::Mutex<Vec<(CompilePhase, u32)>>,
    }
    impl PureCompileControl for QuantumControl {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            assert!(units <= 256);
            self.observations.lock().unwrap().push((phase, units));
            // Checked source authors may flush earlier. This test observes
            // the actual full quantum, rather than assuming the first flush.
            if units == 256 {
                Err(self.cause.clone())
            } else {
                Ok(())
            }
        }
    }
    let columns = (1..=320)
        .map(|id| column(id, &format!("c{id}"), DataType::Int64, false))
        .collect();
    let source = values(columns, vec![(0..320).map(literal_int).collect()]);
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let control = QuantumControl {
            cause: cause.clone(),
            observations: Default::default(),
        };
        assert_eq!(
            lowering_control_error(lower_final_physical_plan(
                &source,
                version(),
                dop(),
                (installation.metadata() as &dyn crate::compiler::SqlFunctionCatalog).snapshot(),
                installation.clone(),
                crate::constant::test_constant_policy(),
                &control
            )),
            cause
        );
        let observed = control.observations.lock().unwrap();
        assert!(observed.iter().all(|(_, units)| *units <= 256));
        assert_eq!(observed.last().map(|(_, units)| *units), Some(256));
        assert_eq!(
            observed.iter().filter(|(_, units)| *units == 256).count(),
            1
        );
    }
}

#[test]
fn physical_lowering_observes_pending_work_before_publishing_a_small_builder() {
    let installation = installation![Identity];

    let source = values(
        vec![column(1, "k", DataType::Int64, false)],
        vec![vec![literal_int(7)]],
    );
    let control = LoweringControl {
        cause: CompileControlError::Cancelled,
        fail_at_entry: false,
        observations: Default::default(),
    };
    assert_eq!(
        lowering_control_error(lower_final_physical_plan(
            &source,
            version(),
            dop(),
            crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
            installation.clone(),
            crate::constant::test_constant_policy(),
            &control
        )),
        CompileControlError::Cancelled
    );
    let observed = control.observations.lock().unwrap();
    // The first short pending-work flush must refuse before a draft is
    // published. Its phase and exact unit count follow the actual author.
    let (_, pending) = observed.last().expect("pending work must be observed");
    assert!((1..256).contains(pending), "observations: {observed:?}");
    assert!(
        observed[..observed.len() - 1]
            .iter()
            .all(|(_, units)| *units == 0),
        "the first positive observation must be the final callback: {observed:?}"
    );
}

#[test]
fn physical_lowering_products_do_not_retain_request_control() {
    let installation = installation![Identity];

    struct Active;
    impl crate::compiler::SqlCancellationObservation for Active {
        fn is_cancelled(&self) -> bool {
            false
        }
    }
    let observation = std::sync::Arc::new(Active);
    let weak = std::sync::Arc::downgrade(&observation);
    let control = crate::compiler::SqlCompileControl::new(None, observation.clone());
    let source = values(
        vec![column(1, "k", DataType::Int64, false)],
        vec![vec![literal_int(7)]],
    );
    let builder = lower_final_physical_plan(
        &source,
        version(),
        dop(),
        crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
        installation.clone(),
        crate::constant::test_constant_policy(),
        &control,
    )
    .unwrap();
    drop(control);
    drop(observation);
    assert!(weak.upgrade().is_none());
    assert_eq!(
        builder
            .finish_observed(&crate::compiler::SqlCompileControl::unbounded())
            .unwrap()
            .plan()
            .clone()
            .fragments()
            .len(),
        1
    );
}
