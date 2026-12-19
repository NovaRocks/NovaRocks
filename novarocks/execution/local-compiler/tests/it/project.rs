// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use crate::fragment_fixture::rng_subset;
use crate::project_fixture::*;
use arrow_array::Float64Array;
use novarocks_functions::{PurePreparationSource, ScalarEvaluationInstance, Selection};
use novarocks_local_compiler::testkit::trace::causes;
use novarocks_local_compiler::{FragmentCompileError, compile_fragment};
use novarocks_local_program::{ProgramNodeId, ProgramNodeKind, StaticSinkProgram};
use novarocks_physical_plan::NodeId;
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, DecimalOverflowPolicy, EvaluationDemand,
    FunctionInstanceState, PureCompileControl,
};

use std::num::NonZeroUsize;
use std::sync::Mutex;

#[test]
fn scalar_result_lowering_preserves_one_empty_row_sparse_sources_and_full_owner() {
    let functions = rng_subset();
    let source = package(&functions, 2);
    let program = compile_fragment(
        connectors(source.clone()),
        &functions,
        options(1),
        &FixtureControl,
    )
    .unwrap();
    let graph = program.graph();
    assert_eq!(graph.nodes().len(), 4);
    assert_eq!(graph.root(), ProgramNodeId::new(3));
    for (index, (node, physical)) in graph.nodes().iter().zip([u32::MAX, 0, 41, 7]).enumerate() {
        assert_eq!(node.physical_sources()[0].get(), physical);
        assert_eq!(node.local_id(), ProgramNodeId::new(index));
    }
    let ProgramNodeKind::Values { values } = graph.nodes()[0].kind() else {
        panic!("actual Values")
    };
    assert_eq!(values.batch().unwrap().num_rows(), 1);
    assert_eq!(values.batch().unwrap().num_columns(), 0);
    assert!(matches!(graph.sink(), Some(StaticSinkProgram::Result)));
    assert_eq!(graph.profile().pipeline_dop().get(), 1);
    assert_eq!(graph.profile().root_sink_dop().unwrap().get(), 1);
    assert_eq!(
        graph.nodes()[3].output_layout().schema().field(0).name(),
        "sample_0"
    );
    assert_eq!(
        graph.nodes()[3].output_layout().schema().field(1).name(),
        "sample_1"
    );
    let ProgramNodeKind::Project { exprs, .. } = graph.nodes()[2].kind() else {
        panic!("actual Project")
    };
    assert_ne!(exprs[0], exprs[1]);
    for expr in exprs {
        let unit = &program.units()[expr.unit.index()];
        assert!(
            matches!(unit.definitions().node(unit.root(expr.root).unwrap().definition).unwrap().kind(),novarocks_expression::StaticExprKind::BoundCall{args} if args.is_empty())
        );
    }
    let unit = &program.units()[exprs[0].unit.index()];
    assert_eq!(unit.calls().len(), 2);
    assert!(program.resolved_calls().calls().is_empty());
    for (&use_id, call) in unit.calls() {
        assert_eq!(call.source(), PurePreparationSource::Frozen);
        let context = unit.control_flow().uses()[&use_id].context;
        assert_eq!(call.call_contract().context(), context.into());
        assert_eq!(context.demand, EvaluationDemand::Value);
        assert_eq!(
            call.call_contract().effects().instance_state,
            FunctionInstanceState::ScalarInstance
        );
        let root = unit.root_of_use(use_id).unwrap();
        assert!(
            exprs
                .iter()
                .any(|reference| reference.root == root && reference.unit == exprs[0].unit)
        );
        let novarocks_expression::evaluator_view::UnitStateTemplate::Scalar { scope, kernel } =
            novarocks_expression::evaluator_view::state_template(unit, use_id).unwrap()
        else {
            panic!("actual scalar state template")
        };
        assert_eq!(scope.root, root);
        assert_eq!(scope.occurrence, use_id);
        assert!(std::ptr::eq(kernel.contract().call(), call.call_contract()));
        assert_eq!(
            kernel.contract().call().decimal_overflow_policy(),
            DecimalOverflowPolicy::OutputNull
        );
    }
    assert_eq!(program.provenance().operators().len(), 4);
    assert!(program.write_recipes().is_empty());
}

#[test]
fn lowered_rand_templates_create_real_independent_instances_and_run_two_batches() {
    let functions = rng_subset();
    let program = compile_fragment(
        connectors(package(&functions, 2)),
        &functions,
        options(1),
        &FixtureControl,
    )
    .unwrap();
    let ProgramNodeKind::Project { exprs, .. } = program.graph().nodes()[2].kind() else {
        panic!("actual Project")
    };
    let unit = &program.units()[exprs[0].unit.index()];
    let mut instances = Vec::new();
    for &site in unit.calls().keys() {
        let novarocks_expression::evaluator_view::UnitStateTemplate::Scalar { kernel, .. } =
            novarocks_expression::evaluator_view::state_template(unit, site).unwrap()
        else {
            panic!("scalar template")
        };
        instances.push(ScalarEvaluationInstance::instantiate(kernel.clone()).unwrap());
    }
    for instance in &mut instances {
        for rows in [2, 3] {
            let output = instance
                .evaluate(Selection::all(rows), &[], &EvaluationControl)
                .unwrap();
            assert!(output.errors().is_empty());
            let array = output
                .values()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            assert_eq!(array.values().len(), rows);
            assert!(
                array
                    .values()
                    .iter()
                    .all(|value| (0.0..1.0).contains(value))
            );
        }
    }
    // Unseeded streams have no deterministic cross-instance numerical oracle;
    // both instances genuinely run the production owner and remain healthy.
    assert_eq!(
        instances[0].retained_upper_bound(),
        instances[1].retained_upper_bound()
    );
}

#[derive(Clone, Copy)]
enum Stop {
    Entry,
    Quantum,
    Positive,
    Call(usize),
}
struct RefusingControl {
    cause: CompileControlError,
    stop: Stop,
    trace: Mutex<Vec<(CompilePhase, u32)>>,
    refused: Mutex<bool>,
}
impl RefusingControl {
    fn new(cause: CompileControlError, stop: Stop) -> Self {
        Self {
            cause,
            stop,
            trace: Mutex::new(vec![]),
            refused: Mutex::new(false),
        }
    }
}
impl PureCompileControl for RefusingControl {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        let mut refused = self.refused.lock().unwrap();
        assert!(
            !*refused,
            "a primary control refusal must not be checked again"
        );
        let mut trace = self.trace.lock().unwrap();
        trace.push((phase, units));
        let stop = match self.stop {
            Stop::Entry => trace.len() == 1,
            Stop::Quantum => units == 256,
            Stop::Positive => units > 0,
            Stop::Call(index) => trace.len() == index,
        };
        if stop {
            *refused = true;
            Err(self.cause.clone())
        } else {
            Ok(())
        }
    }
}

#[test]
fn actual_fragment_lowering_entry_control_is_typed_without_retry() {
    let functions = rng_subset();
    let source = package(&functions, 2);
    for cause in causes() {
        let control = RefusingControl::new(cause.clone(), Stop::Entry);
        let result = compile_fragment(connectors(source.clone()), &functions, options(1), &control);
        assert!(matches!(result, Err(FragmentCompileError::Control(actual)) if actual == cause));
        assert_eq!(
            *control.trace.lock().unwrap(),
            vec![(CompilePhase::LowerProgram, 0)]
        );
    }
}

#[test]
fn wide_actual_rand_project_observes_interior_quantum_and_returns_no_partial_program() {
    let functions = rng_subset();
    let source = package(&functions, 320);
    for cause in causes() {
        let control = RefusingControl::new(cause.clone(), Stop::Quantum);
        let result = compile_fragment(connectors(source.clone()), &functions, options(1), &control);
        assert!(matches!(result, Err(FragmentCompileError::Control(actual)) if actual == cause));
        let trace = control.trace.lock().unwrap();
        assert_eq!(trace.last().unwrap().1, 256);
        assert!(trace.iter().all(|(_, units)| *units <= 256));
    }
}

#[test]
fn physical_dop_domain_refusal_observes_ordinary_error_tail() {
    let functions = rng_subset();
    let source = package(&functions, 2);
    assert!(matches!(
        compile_fragment(
            connectors(source.clone()),
            &functions,
            options(2),
            &FixtureControl
        ),
        Err(FragmentCompileError::Invalid(
            "DOP is outside physical domain"
        ))
    ));
    for cause in causes() {
        let control = RefusingControl::new(cause.clone(), Stop::Positive);
        let result = compile_fragment(connectors(source.clone()), &functions, options(2), &control);
        assert!(matches!(result, Err(FragmentCompileError::Control(actual)) if actual == cause));
        assert_eq!(control.trace.lock().unwrap().last().unwrap().1, 1);
    }
}

#[test]
fn admitted_non_power_of_two_dop_and_wide_result_sink_are_refused() {
    let functions = rng_subset();
    let source = package_with_case(&functions, 2, PackageCase::PowerOfTwoDomain);
    assert!(matches!(
        compile_fragment(connectors(source), &functions, options(3), &FixtureControl),
        Err(FragmentCompileError::Invalid(
            "DOP is outside physical domain"
        ))
    ));
    let mut wide_sink = options(1);
    wide_sink.root_sink_dop = Some(NonZeroUsize::new(2).unwrap());
    assert!(matches!(
        compile_fragment(
            connectors(package(&functions, 2)),
            &functions,
            wide_sink,
            &FixtureControl
        ),
        Err(FragmentCompileError::Unsupported {
            node: None,
            feature: "result sink width for singleton source"
        })
    ));
}

#[test]
fn duplicate_produced_value_refuses_and_multiple_empty_source_rows_preserve_cardinality() {
    let functions = rng_subset();
    let duplicate = package_with_case(&functions, 2, PackageCase::DuplicateProducedValue);
    let project = &duplicate.fragment().nodes()[&NodeId::new(41)];
    assert_eq!(project.output.columns[0], project.output.columns[2]);
    assert!(matches!(
        compile_fragment(
            connectors(duplicate),
            &functions,
            options(1),
            &FixtureControl
        ),
        Err(FragmentCompileError::Invalid(
            "independent project roots share a produced value"
        ))
    ));
    let two_rows = package_with_case(&functions, 2, PackageCase::TwoEmptyRows);
    let program = compile_fragment(
        connectors(two_rows),
        &functions,
        options(1),
        &FixtureControl,
    )
    .unwrap();
    let ProgramNodeKind::Values { values } = program.graph().nodes()[0].kind() else {
        panic!("actual Values source");
    };
    assert_eq!(values.batch().unwrap().num_rows(), 2);
    assert_eq!(values.batch().unwrap().num_columns(), 0);
    assert_eq!(
        program
            .units()
            .iter()
            .map(|unit| unit.calls().len())
            .sum::<usize>(),
        2
    );
}

#[test]
fn frozen_rand_claims_and_missing_installed_function_fail_exact_preparation() {
    let functions = rng_subset();
    let forged = package_with_case(&functions, 2, PackageCase::ForgedEffects);
    assert!(matches!(
        compile_fragment(connectors(forged), &functions, options(1), &FixtureControl),
        Err(FragmentCompileError::Owner {
            phase: "expressions",
            ..
        })
    ));
    let missing = package_with_case(&functions, 2, PackageCase::MissingFunction);
    assert!(matches!(
        compile_fragment(connectors(missing), &functions, options(1), &FixtureControl),
        Err(FragmentCompileError::Owner {
            phase: "expressions",
            ..
        })
    ));
}

#[test]
fn every_actual_small_fragment_callback_preserves_primary_control_and_exact_prefix() {
    let functions = rng_subset();
    let source = package(&functions, 2);
    let recorder = RefusingControl::new(CompileControlError::Cancelled, Stop::Call(usize::MAX));
    let _program = compile_fragment(
        connectors(source.clone()),
        &functions,
        options(1),
        &recorder,
    )
    .unwrap();
    let successful = recorder.trace.lock().unwrap().clone();
    assert!(successful.iter().any(|(_, units)| *units > 0));
    for index in 1..=successful.len() {
        for cause in causes() {
            let control = RefusingControl::new(cause.clone(), Stop::Call(index));
            let result =
                compile_fragment(connectors(source.clone()), &functions, options(1), &control);
            assert!(
                matches!(result, Err(FragmentCompileError::Control(actual)) if actual == cause),
                "callback {index} must preserve {cause:?}"
            );
            assert_eq!(
                *control.trace.lock().unwrap(),
                successful[..index],
                "callback {index} must preserve the actual original-control prefix"
            );
        }
    }
}
