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

use crate::testkit::creator::*;
use crate::testkit::trace::causes;

use arrow_schema::DataType;
use novarocks_functions::ConstantValidation;
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, FunctionValueType, ValueSchemaCreationFactory,
};
use std::alloc::Layout;
use std::sync::Arc;
use std::sync::atomic::Ordering;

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
    let pools = novarocks_physical_plan::ConstantPools::empty();
    let mut malformed = nonempty_original_request();
    malformed.logical_argument_count = malformed.arguments.len() + 1;
    let factory = Factory::new();
    // An independently failing holder must not replace the original gate.
    *factory.observations.request_stop.lock().unwrap() = Some(1);
    let error = materialize_created_request(&malformed, &pools, &factory).unwrap_err();
    assert!(matches!(
        error,
        F::Owner(O::Invalid(
            "original request logical argument count exceeds channels"
        ))
    ));
    assert_eq!(factory.observations.next_scope.load(Ordering::SeqCst), 0);
    assert_eq!(factory.observations.held.load(Ordering::SeqCst), 0);
    assert!(!factory.observations.events().iter().any(|event| matches!(
        event,
        Event::Holder(..) | Event::Exact(..) | Event::Opaque(..)
    )));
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

#[test]
fn wide_original_request_funds_only_real_backing_and_releases_partial_arguments() {
    use crate::expressions::ExpressionCreationFailure as F;
    use novarocks_physical_plan::StaticFunctionArgument as A;
    let pools = novarocks_physical_plan::ConstantPools::empty();
    let mut source = nonempty_original_request();
    let mut arguments = vec![source.arguments[0].clone(); 4097];
    arguments[1] = source.arguments[1].clone();
    let A::Lambda {
        parameter_types, ..
    } = &mut arguments[1]
    else {
        panic!("missing original lambda");
    };
    *parameter_types = novarocks_scalar_types::FunctionParameterTypes::from_pure_boxed(
        vec![parameter_types[0].clone(); 4097].into(),
    );
    source.logical_argument_count = arguments.len();
    source.arguments = arguments.into();
    let backing = Layout::array::<novarocks_functions::FunctionArgument>(4097).unwrap();
    let limited = Factory::with_scope_limit(backing.size() - 1);
    assert!(matches!(
        materialize_created_request(&source, &pools, &limited),
        Err(F::Creator(FirstH(actual))) if Arc::ptr_eq(&actual, &limited.token)
    ));
    assert_eq!(limited.observations.held.load(Ordering::SeqCst), 0);
    assert_eq!(
        operation_quotes(&limited.observations.events()),
        [(backing.size(), backing.align())]
    );

    let run = || {
        let factory = Factory::with_scope_limit(usize::MAX);
        let result = materialize_created_request(&source, &pools, &factory).unwrap();
        assert_materialized_source(&source, &result);
        drop(result);
        assert_eq!(factory.observations.held.load(Ordering::SeqCst), 0);
        factory.observations.events()
    };
    let trace = run();
    let controls: Vec<_> = trace
        .iter()
        .enumerate()
        .filter_map(|(i, event)| matches!(event, Event::Control(..)).then_some(i))
        .collect();
    for at in [
        controls[controls.len() / 2],
        controls[controls.len() - 2],
        controls[controls.len() - 1],
    ] {
        for cause in causes() {
            let factory = Factory::with_scope_limit(usize::MAX);
            *factory.observations.control_stop.lock().unwrap() = Some((at, cause.clone()));
            assert!(matches!(
                materialize_created_request(&source, &pools, &factory),
                Err(F::Control(actual)) if actual == cause
            ));
            assert_eq!(factory.observations.events(), trace[..=at]);
            assert_eq!(factory.observations.held.load(Ordering::SeqCst), 0);
            assert_eq!(run(), trace);
        }
    }
}
