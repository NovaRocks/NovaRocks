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

//! Validate the real frozen RAND signature and control prefix using its original request.
use super::assert_rand;
use crate::fragment_fixture::rng_subset;
use crate::project_fixture::*;
use novarocks_local_compiler::compile_fragment;
use novarocks_local_compiler::testkit::creator::*;
use novarocks_local_compiler::testkit::trace::causes;

use novarocks_expression_types::ExprKind;
use novarocks_functions::{
    CallEffectInput, CheckedCallPreparationFailure, CheckedOwnerFailure,
    FunctionBindingCreationFailure, FunctionBindingError, FunctionSpecializationFailure,
    KernelFailure, PureCallPreparation, PureEngineFunctionCatalog, ScopedExpressionEffects,
};
use novarocks_local_program::{LocalProgram, ProgramNodeKind};
use novarocks_physical_plan::{FragmentPackage, NodeId};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
    ValueSchemaCreationFactory,
};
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
    let request = novarocks_physical_plan::materialize_call_request_observed(
        original,
        source.constants(),
        &mut work,
        novarocks_functions::MAX_CALL_EFFECT_ARGUMENTS,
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
#[test]
fn actual_public_frozen_preparation_uses_one_completed_signature_author_and_no_scope_escape() {
    let functions = rng_subset();
    let source = package(&functions, 2);
    let program = compile_fragment(
        connectors(source.clone()),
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
        connectors(source.clone()),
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
        connectors(source.clone()),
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
