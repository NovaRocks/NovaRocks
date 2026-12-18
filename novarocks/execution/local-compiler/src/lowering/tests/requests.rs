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

//! Observe the private frozen request materializer and first creator refusal.

use crate::compile_fragment;
use crate::fixtures::rng_subset;
use crate::testkit::creator::*;
use crate::testkit::project::*;
use crate::testkit::trace::causes;

use arrow_schema::DataType;
use novarocks_expression_types::ExprKind;
use novarocks_functions::{
    CallEffectInput, CheckedCallPreparationFailure, CheckedOwnerFailure, ConstantValidation,
    FunctionBindingCreationFailure, FunctionBindingError, FunctionSpecializationFailure,
    KernelFailure, PureCallPreparation, PureEngineFunctionCatalog, ScopedExpressionEffects,
};
use novarocks_local_program::{LocalProgram, ProgramNodeKind};
use novarocks_physical_plan::{FragmentPackage, NodeId};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, FunctionValueType, PureCompileControl,
    ValueSchemaCreationFactory,
};
use std::alloc::Layout;
use std::sync::Arc;
use std::sync::atomic::Ordering;

fn with_actual_call<R>(
    source: &FragmentPackage,
    program: &LocalProgram,
    body: impl FnOnce(
        CallEffectInput<'_>,
        Arc<novarocks_functions::FunctionBindingSelection>,
        &novarocks_scalar_types::CallEffects,
    ) -> R,
) -> R {
    let project = program
        .graph()
        .nodes()
        .iter()
        .find(|node| node.physical_sources().iter().any(|id| id.get() == 41))
        .unwrap();
    let ProgramNodeKind::Project { exprs, .. } = project.kind() else {
        panic!("actual RAND project")
    };
    let reference = exprs[0];
    let compiled = program.unit(reference.unit).unwrap();
    let root = compiled.root(reference.root).unwrap();
    let call = &compiled.calls()[&root.use_id];
    let contract = call.call_contract();
    let unit = source.fragment().nodes()[&NodeId::new(41)]
        .expressions
        .as_ref()
        .unwrap();
    let frozen = &unit.claims()[&root.use_id];
    let invocation = &unit.control_flow().uses()[&frozen.context.use_id];
    let definition = unit.definition(invocation.definition).unwrap();
    let ExprKind::FunctionCall { function, args } = &definition.kind else {
        panic!("actual frozen RAND call")
    };
    assert!(args.is_empty());
    assert!(invocation.arguments.is_empty());
    let original = &unit.requests()[&invocation.definition];
    let mut work =
        CompileCheckpoints::try_new(&FixtureControl, CompilePhase::FunctionSpecialization).unwrap();
    let request = crate::original_requests::materialize_call_request_observed(
        original,
        source.constants(),
        &mut work,
    )
    .unwrap();
    work.finish().unwrap();
    assert_eq!(request.request().logical_argument_count, 0);
    assert_eq!(function.function_id, *contract.function_id());
    assert_eq!(
        novarocks_scalar_types::CallEffectContext::from(frozen.context),
        contract.context()
    );
    let selected = contract.selected_owner().clone();
    let input = CallEffectInput {
        context: frozen.context.into(),
        argument_uses: novarocks_functions::CallArgumentUses::SelectedChannels(&[]),
        function_id: &function.function_id,
        kind: function.kind,
        selected: selected.as_ref(),
        request: request.request(),
        environment: &frozen.effects.environment,
        parameters: source.parameters(),
        decimal_overflow_policy: frozen.decimal_overflow_policy,
        proof_scope: frozen.effects.proof_scope,
    };
    body(input, selected.clone(), &frozen.effects)
}
fn preparation(
    functions: &PureEngineFunctionCatalog,
    input: CallEffectInput<'_>,
    selected: Arc<novarocks_functions::FunctionBindingSelection>,
    effects: &novarocks_scalar_types::CallEffects,
    scope: &mut Scope,
    control: &dyn PureCompileControl,
) -> Result<novarocks_functions::PureCallSpecialization, CheckedCallPreparationFailure<FirstH>> {
    functions.prepare_frozen_with_creator_in(
        input,
        selected,
        effects,
        PureCallPreparation::Scalar {
            arguments: ScopedExpressionEffects::pure_value(
                input.context.expression().expect("actual scalar context"),
            ),
        },
        scope,
        control,
    )
}
fn operation_quotes(events: &[Event]) -> Vec<(usize, usize)> {
    events
        .iter()
        .filter_map(|event| match event {
            Event::Exact(_, size, align) => Some((*size, *align)),
            Event::Opaque(_, bytes) => Some((*bytes, 0)),
            _ => None,
        })
        .collect()
}
#[test]
fn actual_public_frozen_preparation_uses_one_completed_signature_author_and_no_scope_escape() {
    let functions = rng_subset();
    let source = package(&functions, 2);
    let program = compile_fragment(
        providers(source.clone()),
        &functions,
        options(1),
        &FixtureControl,
    )
    .unwrap();
    let late = with_actual_call(&source, &program, |input, selected, effects| {
        let pure = functions
            .prepare_frozen(
                input,
                selected.clone(),
                effects,
                PureCallPreparation::Scalar {
                    arguments: ScopedExpressionEffects::pure_value(
                        input.context.expression().expect("actual scalar context"),
                    ),
                },
                &FixtureControl,
            )
            .unwrap();
        let factory = Factory::new();
        let observations = factory.observations.clone();
        let mut scope = factory.begin_scope().unwrap();
        observations.start();
        functions
            .metadata()
            .validate_frozen_selection_with_creator_in(
                input.function_id,
                input.kind,
                &selected,
                input.request,
                &mut scope,
                observations.as_ref(),
            )
            .unwrap();
        let signature = operation_quotes(&observations.events());
        assert!(!signature.is_empty());
        drop(scope);
        assert_eq!(observations.held.load(Ordering::SeqCst), 0);
        let mut scope = factory.begin_scope().unwrap();
        observations.start();
        let prepared = preparation(
            &functions,
            input,
            selected,
            effects,
            &mut scope,
            observations.as_ref(),
        )
        .unwrap();
        assert_eq!(
            operation_quotes(&observations.events()),
            signature,
            "effect and prepare replay do not construct a second selected type"
        );
        assert_eq!(prepared.call_contract(), pure.call_contract());
        assert_eq!(prepared.effects(), pure.effects());
        drop(scope);
        assert_eq!(observations.held.load(Ordering::SeqCst), 0);
        assert_eq!(observations.scope_exits.load(Ordering::SeqCst), 2);
        drop(factory);
        assert_eq!(observations.factory_exits.load(Ordering::SeqCst), 1);
        assert_rand(&rng_subset(), &prepared);
        prepared
    });
    drop(program);
    drop(source);
    drop(functions);
    assert_rand(&rng_subset(), &late);
}
#[test]
fn actual_public_frozen_preparation_primary_h_preserves_each_request_prefix() {
    let functions = rng_subset();
    let source = package(&functions, 1);
    let program = compile_fragment(
        providers(source.clone()),
        &functions,
        options(1),
        &FixtureControl,
    )
    .unwrap();
    with_actual_call(&source, &program, |input, selected, effects| {
        let good = Factory::new();
        let mut scope = good.begin_scope().unwrap();
        good.observations.start();
        preparation(
            &functions,
            input,
            selected.clone(),
            effects,
            &mut scope,
            good.observations.as_ref(),
        )
        .unwrap();
        let trace = good.observations.events();
        let requests: Vec<_> = trace
            .iter()
            .enumerate()
            .filter_map(|(at, event)| {
                matches!(event, Event::Exact(..) | Event::Opaque(..)).then_some(at)
            })
            .collect();
        assert!(!requests.is_empty());
        for at in requests {
            let factory = Factory::new();
            let mut scope = factory.begin_scope().unwrap();
            factory.observations.start();
            *factory.observations.request_stop.lock().unwrap() = Some(at);
            let result = preparation(
                &functions,
                input,
                selected.clone(),
                effects,
                &mut scope,
                factory.observations.as_ref(),
            );
            let Err(CheckedCallPreparationFailure::Binding(
                FunctionBindingCreationFailure::Creator(FirstH(token)),
            )) = result
            else {
                panic!("original first H, no control replacement")
            };
            assert!(Arc::ptr_eq(&token, &factory.token));
            assert_eq!(factory.observations.events(), trace[..=at]);
            drop(scope);
            assert_eq!(factory.observations.held.load(Ordering::SeqCst), 0);
        }
    });
}
fn checked_control(error: CheckedCallPreparationFailure<FirstH>) -> Option<CompileControlError> {
    match error {
        CheckedCallPreparationFailure::Binding(FunctionBindingCreationFailure::Binding(
            FunctionBindingError::Control(cause),
        )) => Some(cause),
        CheckedCallPreparationFailure::Preparation(CheckedOwnerFailure::Original(
            FunctionSpecializationFailure::Control(cause),
        )) => Some(cause),
        CheckedCallPreparationFailure::Preparation(CheckedOwnerFailure::Original(
            FunctionSpecializationFailure::Kernel(KernelFailure::Cancelled),
        )) => Some(CompileControlError::Cancelled),
        CheckedCallPreparationFailure::Preparation(CheckedOwnerFailure::Original(
            FunctionSpecializationFailure::Kernel(KernelFailure::DeadlineExceeded),
        )) => Some(CompileControlError::DeadlineExceeded),
        CheckedCallPreparationFailure::Preparation(CheckedOwnerFailure::Original(
            FunctionSpecializationFailure::Kernel(KernelFailure::ResourceExhausted),
        )) => Some(CompileControlError::ResourceExhausted),
        _ => None,
    }
}
#[test]
fn actual_public_frozen_preparation_control_prefixes_have_no_creator_or_footer_tail() {
    let functions = rng_subset();
    let source = package(&functions, 1);
    let program = compile_fragment(
        providers(source.clone()),
        &functions,
        options(1),
        &FixtureControl,
    )
    .unwrap();
    with_actual_call(&source, &program, |input, selected, effects| {
        let good = Factory::new();
        let mut scope = good.begin_scope().unwrap();
        good.observations.start();
        preparation(
            &functions,
            input,
            selected.clone(),
            effects,
            &mut scope,
            good.observations.as_ref(),
        )
        .unwrap();
        let trace = good.observations.events();
        for (at, event) in trace.iter().enumerate() {
            if !matches!(event, Event::Control(..)) {
                continue;
            }
            for cause in causes() {
                let factory = Factory::new();
                let mut scope = factory.begin_scope().unwrap();
                factory.observations.start();
                *factory.observations.control_stop.lock().unwrap() = Some((at, cause.clone()));
                assert_eq!(
                    checked_control(
                        preparation(
                            &functions,
                            input,
                            selected.clone(),
                            effects,
                            &mut scope,
                            factory.observations.as_ref()
                        )
                        .unwrap_err()
                    ),
                    Some(cause)
                );
                assert_eq!(factory.observations.events(), trace[..=at]);
                drop(scope);
                assert_eq!(factory.observations.held.load(Ordering::SeqCst), 0);
            }
        }
    });
}

// A real original source request uses both shared Value and Lambda channels.
// Its immutable complete types are FE-authored, not inferred from a carrier.
fn nonempty_original_request() -> novarocks_expression_types::PhysicalCallRequest {
    use novarocks_physical_plan::StaticFunctionArgument as A;
    let json = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        novarocks_scalar_types::ValueLogicalType::Json,
    )
    .unwrap();
    let uuid = FunctionValueType::try_with_logical_type(
        DataType::FixedSizeBinary(16),
        false,
        novarocks_scalar_types::ValueLogicalType::Uuid,
    )
    .unwrap();
    novarocks_expression_types::PhysicalCallRequest {
        json_path: None,
        arguments: vec![
            A::Value {
                value_type: json.clone(),
                constant: None,
            },
            A::Lambda {
                parameter_types: novarocks_scalar_types::FunctionParameterTypes::from_pure_boxed(
                    vec![uuid].into_boxed_slice(),
                ),
                result_type: json.clone(),
            },
        ]
        .into_boxed_slice(),
        logical_argument_count: 2,
        expected_result_type: Some(json),
    }
}
fn materialize_created_request<'a>(
    source: &'a novarocks_expression_types::PhysicalCallRequest,
    pools: &novarocks_physical_plan::ConstantPools,
    factory: &Factory,
) -> Result<
    novarocks_physical_plan::MaterializedCallRequest<'a>,
    crate::expressions::ExpressionCreationFailure<FirstH>,
> {
    let mut work = CompileCheckpoints::try_new(
        factory.observations.as_ref(),
        CompilePhase::FunctionSpecialization,
    )?;
    crate::original_requests::materialize_call_request_created(
        source,
        pools,
        &mut work,
        Some((factory, &ConstantValidation::INPUT_DERIVED)),
    )
}
fn assert_materialized_source(
    source: &novarocks_expression_types::PhysicalCallRequest,
    materialized: &novarocks_physical_plan::MaterializedCallRequest<'_>,
) {
    use novarocks_physical_plan::StaticFunctionArgument as A;
    let actual = materialized.request();
    assert_eq!(actual.logical_argument_count, source.logical_argument_count);
    assert_eq!(actual.arguments.len(), source.arguments.len());
    assert!(std::ptr::eq(
        actual.expected_result_type.unwrap(),
        source.expected_result_type.as_ref().unwrap()
    ));
    let (
        A::Value {
            value_type: expected,
            constant: None,
        },
        novarocks_functions::FunctionArgument::Value {
            value_type: actual,
            constant: None,
        },
    ) = (&source.arguments[0], &actual.arguments[0])
    else {
        panic!("original Value channel");
    };
    assert_eq!(actual, expected);
    assert_eq!(
        actual.logical_type(),
        novarocks_scalar_types::ValueLogicalType::Json
    );
    assert!(
        actual
            .typed_binding()
            .value_type()
            .shares_storage(expected.typed_binding().value_type())
    );
    assert!(
        actual
            .typed_binding()
            .layout()
            .shares_storage(expected.typed_binding().layout())
    );
    let (
        A::Lambda {
            parameter_types: expected,
            result_type: expected_result,
        },
        novarocks_functions::FunctionArgument::Lambda {
            parameter_types: actual,
            result_type: actual_result,
        },
    ) = (&source.arguments[1], &materialized.request().arguments[1])
    else {
        panic!("original Lambda channel");
    };
    assert_eq!(actual, expected);
    assert!(std::ptr::eq(
        actual.as_slice().as_ptr(),
        expected.as_slice().as_ptr()
    ));
    assert_eq!(
        actual[0].logical_type(),
        novarocks_scalar_types::ValueLogicalType::Uuid
    );
    assert_eq!(actual_result, expected_result);
    assert!(
        actual_result
            .typed_binding()
            .value_type()
            .shares_storage(expected_result.typed_binding().value_type())
    );
}

#[test]
fn actual_nonempty_original_request_quotes_its_backing_and_survives_factory_exit() {
    let source = nonempty_original_request();
    let pools = novarocks_physical_plan::ConstantPools::empty();
    let factory = Factory::new();
    let observations = Arc::clone(&factory.observations);
    let materialized = materialize_created_request(&source, &pools, &factory).unwrap();
    let backing =
        Layout::array::<novarocks_functions::FunctionArgument>(source.arguments.len()).unwrap();
    let backing_quotes = operation_quotes(&observations.events());
    assert!(
        !backing_quotes.is_empty(),
        "actual argument backing is admitted"
    );
    assert!(
        backing_quotes
            .iter()
            .all(|layout| *layout == (backing.size(), backing.align())),
        "only argument backing is new; source types and guarded Lambda parameters are shared"
    );
    let trace = observations.events();
    let header_flush = trace.iter().position(|event| matches!(event, Event::Control(CompilePhase::FunctionSpecialization, units) if *units > 0)).unwrap();
    let first_holder = trace
        .iter()
        .position(|event| matches!(event, Event::Holder(..)))
        .unwrap();
    assert!(header_flush < first_holder);
    assert_eq!(observations.next_scope.load(Ordering::SeqCst), 1);
    assert_eq!(
        observations.scope_exits.load(Ordering::SeqCst),
        0,
        "the local scope has exited but request backing is still independently held"
    );
    assert!(observations.held.load(Ordering::SeqCst) >= backing.size());
    assert_materialized_source(&source, &materialized);
    drop(factory);
    assert_eq!(observations.factory_exits.load(Ordering::SeqCst), 1);
    assert_eq!(observations.scope_exits.load(Ordering::SeqCst), 0);
    assert_materialized_source(&source, &materialized);
    drop(materialized);
    assert_eq!(observations.held.load(Ordering::SeqCst), 0);
    assert_eq!(observations.scope_exits.load(Ordering::SeqCst), 1);

    // The existing caller-owned Scope port keeps its original callback sequence:
    // only the lazy factory route adds the actual holder at the reserve slot.
    let direct_factory = Factory::new();
    let mut direct_scope = direct_factory.begin_scope().unwrap();
    direct_factory.observations.start();
    let mut direct_work = CompileCheckpoints::try_new(
        direct_factory.observations.as_ref(),
        CompilePhase::FunctionSpecialization,
    )
    .unwrap();
    let direct = novarocks_physical_plan::materialize_call_request_with_creator_in(
        &source,
        &pools,
        &mut direct_scope,
        &mut direct_work,
        novarocks_functions::MAX_CALL_EFFECT_ARGUMENTS,
    )
    .unwrap();
    let without_holder: Vec<_> = trace
        .into_iter()
        .filter(|event| !matches!(event, Event::Holder(..)))
        .collect();
    assert_eq!(direct_factory.observations.events(), without_holder);
    assert_materialized_source(&source, &direct);
    drop(direct_scope);
    assert_eq!(
        direct_factory
            .observations
            .scope_exits
            .load(Ordering::SeqCst),
        0
    );
    drop(direct);
    assert_eq!(direct_factory.observations.held.load(Ordering::SeqCst), 0);
    assert_eq!(
        direct_factory
            .observations
            .scope_exits
            .load(Ordering::SeqCst),
        1
    );

    // The original pure facade stays the same source author and callback trace.
    let pure_control = Factory::new();
    let mut work = CompileCheckpoints::try_new(
        pure_control.observations.as_ref(),
        CompilePhase::FunctionSpecialization,
    )
    .unwrap();
    let pure =
        crate::original_requests::materialize_call_request_observed(&source, &pools, &mut work)
            .unwrap();
    let expected_trace = pure_control.observations.events();
    let none_control = Factory::new();
    let mut work = CompileCheckpoints::try_new(
        none_control.observations.as_ref(),
        CompilePhase::FunctionSpecialization,
    )
    .unwrap();
    let none = crate::original_requests::materialize_call_request_created::<FirstH, Factory>(
        &source, &pools, &mut work, None,
    )
    .unwrap();
    assert_materialized_source(&source, &pure);
    assert_materialized_source(&source, &none);
    assert_eq!(none_control.observations.events(), expected_trace);
    assert_eq!(
        none_control.observations.next_scope.load(Ordering::SeqCst),
        0
    );
}

#[test]
fn actual_nonempty_original_request_preserves_each_first_h_and_control_prefix_without_tail() {
    use crate::expressions::ExpressionCreationFailure as F;
    let source = nonempty_original_request();
    let pools = novarocks_physical_plan::ConstantPools::empty();
    let good = Factory::new();
    let materialized = materialize_created_request(&source, &pools, &good).unwrap();
    let trace = good.observations.events();
    assert!(trace.iter().any(|event| matches!(event, Event::Exact(..))));
    drop(materialized);
    assert_eq!(good.observations.held.load(Ordering::SeqCst), 0);
    for (at, event) in trace.iter().enumerate() {
        if matches!(
            event,
            Event::Holder(..) | Event::Exact(..) | Event::Opaque(..)
        ) {
            let factory = Factory::new();
            *factory.observations.request_stop.lock().unwrap() = Some(at);
            match materialize_created_request(&source, &pools, &factory) {
                Err(F::Creator(FirstH(actual))) => assert!(Arc::ptr_eq(&actual, &factory.token)),
                other => panic!("originating argument container H changed: {other:?}"),
            }
            assert_eq!(factory.observations.events(), trace[..=at]);
            assert_eq!(factory.observations.held.load(Ordering::SeqCst), 0);
            assert_eq!(
                factory.observations.scope_exits.load(Ordering::SeqCst),
                usize::from(!matches!(event, Event::Holder(..)))
            );
        }
        if matches!(event, Event::Control(..)) {
            for cause in causes() {
                let factory = Factory::new();
                *factory.observations.control_stop.lock().unwrap() = Some((at, cause.clone()));
                assert!(
                    matches!(materialize_created_request(&source, &pools, &factory), Err(F::Control(actual)) if actual == cause)
                );
                assert_eq!(factory.observations.events(), trace[..=at]);
                assert_eq!(factory.observations.held.load(Ordering::SeqCst), 0);
            }
        }
    }
}

#[test]
fn original_request_header_gates_and_pending_control_precede_lazy_scope_creation() {
    use crate::expressions::{ExpressionCreationFailure as F, ExpressionLoweringError as O};
    use novarocks_physical_plan::StaticFunctionArgument as A;
    let pools = novarocks_physical_plan::ConstantPools::empty();
    for axis in 0..3 {
        let mut source = nonempty_original_request();
        match axis {
            0 => source.logical_argument_count = source.arguments.len() + 1,
            1 => {
                source.arguments = vec![
                    source.arguments[0].clone();
                    novarocks_functions::MAX_CALL_EFFECT_ARGUMENTS + 1
                ]
                .into_boxed_slice();
                source.logical_argument_count = source.arguments.len();
            }
            2 => {
                let A::Lambda {
                    parameter_types, ..
                } = &mut source.arguments[1]
                else {
                    unreachable!()
                };
                *parameter_types = novarocks_scalar_types::FunctionParameterTypes::from_pure_boxed(
                    vec![
                        parameter_types[0].clone();
                        novarocks_functions::MAX_CALL_EFFECT_ARGUMENTS + 1
                    ]
                    .into_boxed_slice(),
                );
            }
            _ => unreachable!(),
        }
        let factory = Factory::new();
        // An independently failing holder must not replace the original gate.
        *factory.observations.request_stop.lock().unwrap() = Some(1);
        let error = materialize_created_request(&source, &pools, &factory).unwrap_err();
        if axis == 0 {
            assert!(matches!(
                error,
                F::Owner(O::Invalid(
                    "original request logical argument count exceeds channels"
                ))
            ));
        } else {
            assert!(matches!(
                error,
                F::Control(CompileControlError::ResourceExhausted)
            ));
        }
        assert_eq!(factory.observations.next_scope.load(Ordering::SeqCst), 0);
        assert_eq!(factory.observations.held.load(Ordering::SeqCst), 0);
        assert!(!factory.observations.events().iter().any(|event| matches!(
            event,
            Event::Holder(..) | Event::Exact(..) | Event::Opaque(..)
        )));
    }
    let source = nonempty_original_request();
    for cause in causes() {
        let factory = Factory::new();
        let mut work = CompileCheckpoints::try_new(
            factory.observations.as_ref(),
            CompilePhase::FunctionSpecialization,
        )
        .unwrap();
        work.step().unwrap();
        *factory.observations.control_stop.lock().unwrap() = Some((1, cause.clone()));
        *factory.observations.request_stop.lock().unwrap() = Some(2);
        assert!(
            matches!(crate::original_requests::materialize_call_request_created(
            &source, &pools, &mut work, Some((&factory, &ConstantValidation::INPUT_DERIVED)),
        ), Err(F::Control(actual)) if actual == cause)
        );
        assert_eq!(factory.observations.next_scope.load(Ordering::SeqCst), 0);
        assert_eq!(factory.observations.events().len(), 2);
    }

    let source = novarocks_expression_types::PhysicalCallRequest {
        json_path: None,
        arguments: Box::new([]),
        logical_argument_count: 0,
        expected_result_type: None,
    };
    let factory = Factory::new();
    let empty = materialize_created_request(&source, &pools, &factory).unwrap();
    assert!(empty.request().arguments.is_empty());
    assert_eq!(factory.observations.next_scope.load(Ordering::SeqCst), 0);
    drop(empty);
    assert_eq!(factory.observations.held.load(Ordering::SeqCst), 0);
}
