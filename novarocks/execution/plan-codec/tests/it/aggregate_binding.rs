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

use arrow::datatypes::DataType;
use novarocks_plan_codec::{
    physical_aggregate_binding_v2::{
        decode_state_argument_contract, prepare_aggregate_binding_headers,
        testkit::{
            Control, SOURCE, definition, definitions, functions, prefixes, types, with_functions,
        },
    },
    physical_binding_v2::{
        BindingCodecError, BindingProjectionLimits, prepare_function_binding_headers,
        testkit::{CAUSES, FUNCTION_SOURCE, limits},
    },
};
use novarocks_proto::{physical_control_v2, physical_package_v2 as wire};
use novarocks_scalar_types::{AggregateStateArgumentContract, ValueLogicalType};
use std::sync::{Mutex, atomic::AtomicBool};

fn check(
    definitions: &[wire::AggregateBindingDefinition],
    source: usize,
    bounds: BindingProjectionLimits,
    control: &Control,
) -> Result<(), BindingCodecError> {
    with_functions(control, |functions| {
        control.activate();
        prepare_aggregate_binding_headers(definitions, functions, source, bounds).map(|_| ())
    })
}

#[test]
fn receiving_aggregate_headers_borrow_all_phases_sparse_ids_and_exact_type_owner() {
    let definitions = definitions();
    let control = Control::default();
    with_functions(&control, |functions| {
        control.activate();
        let token =
            prepare_aggregate_binding_headers(&definitions, functions, SOURCE, limits()).unwrap();
        assert!(std::ptr::eq(token.as_wire(), definitions.as_slice()));
        assert!(std::ptr::eq(token.functions(), functions));
        assert!(std::ptr::eq(
            token.functions().type_table(),
            functions.type_table()
        ));
        assert_eq!(token.facts().definition_count, 4);
        assert_eq!(token.facts().type_reference_count, 4);
        assert_eq!(
            token.facts().request_bytes_upper_bound,
            4 * size_of::<usize>()
        );
        for original in &definitions {
            let actual = token.definition(original.id).unwrap().unwrap();
            assert!(std::ptr::eq(actual, original));
            assert_eq!(actual.logical_argument_count, 0);
            assert_eq!(actual.phase, original.phase);
            assert_eq!(
                actual.intermediate_value_type_id,
                original.intermediate_value_type_id
            );
        }
        assert!(token.definition(123).unwrap().is_none());
        let root = functions.type_table().value_type(0).unwrap();
        let DataType::Struct(fields) = &root.data_type() else {
            panic!("original nested type");
        };
        assert!(fields[0].metadata().as_arc().is_none());
        assert_eq!(fields[0].name(), "nested");
        assert!(!fields[0].is_nullable());
        assert_eq!(
            functions
                .type_table()
                .value_type(u32::MAX)
                .unwrap()
                .logical_type(),
            ValueLogicalType::Json
        );
    });
}

#[test]
fn receiving_state_argument_contract_is_mandatory_closed_and_independent_of_phase() {
    // Both contracts are explicit owner facts, independent of these identical
    // function signatures, state formats and all four phase representations.
    for (code, expected) in [
        (1, AggregateStateArgumentContract::ExactSignature),
        (
            2,
            AggregateStateArgumentContract::ValueRootNullabilityIndependent,
        ),
    ] {
        let mut definitions = definitions();
        for definition in &mut definitions {
            definition.state_argument_contract = code;
        }
        let control = Control::default();
        with_functions(&control, |functions| {
            control.activate();
            let token =
                prepare_aggregate_binding_headers(&definitions, functions, SOURCE, limits())
                    .unwrap();
            for original in &definitions {
                let borrowed = token.definition(original.id).unwrap().unwrap();
                assert!(std::ptr::eq(borrowed, original));
                assert_eq!(borrowed.state_argument_contract, code);
                assert_eq!(decode_state_argument_contract(code).unwrap(), expected);
            }
        });
        prefixes(
            |control| check(&definitions, SOURCE, limits(), control),
            true,
            true,
        );
    }
    for code in [0, -1, 3, i32::MAX] {
        let mut definitions = definitions();
        definitions[0].state_argument_contract = code;
        assert!(matches!(
            check(&definitions, SOURCE, limits(), &Control::default()),
            Err(BindingCodecError::InvalidShape(
                "aggregate header state argument contract is absent or unknown"
            ))
        ));
        let baseline = Control::default();
        assert!(check(&definitions, SOURCE, limits(), &baseline).is_err());
        let trace = baseline.trace.lock().unwrap().clone();
        // The completed closed-enum check reaches the ordinary footer, before
        // any sparse-index allocation or function lookup.
        assert!(trace.last().unwrap().1 > 0);
        prefixes(
            |control| check(&definitions, SOURCE, limits(), control),
            false,
            true,
        );
    }
}

#[test]
fn receiving_headers_accept_long_state_format() {
    let mut definitions = definitions();
    definitions[0].state_format = "x".repeat(1025);
    check(&definitions, SOURCE, limits(), &Control::default()).unwrap();
}

#[test]
fn receiving_aggregate_header_presence_kind_identity_and_duplicate_failures_are_exact() {
    for case in 0..13 {
        let mut definitions = definitions();
        match case {
            0 => definitions[0].function_binding_id = None,
            1 => definitions[0].function_binding_id = Some(77),
            2 => definitions[0].function_binding_id = Some(u32::MAX),
            3 => definitions[0].function_binding_id = Some(9),
            4 => definitions[0].intermediate_value_type_id = None,
            5 => definitions[0].intermediate_value_type_id = Some(77),
            6 => definitions[0].phase = None,
            7 => definitions[0].phase = Some(wire::AggregatePhase { kind: None }),
            8 => definitions[0].state_format.clear(),
            9 => definitions[0].state_format = "state with space".into(),
            10 => definitions[0].state_format = "state|v1".into(),
            11 => definitions[0].state_format = "state,函".into(),
            12 => definitions[0].id = definitions[1].id,
            _ => unreachable!(),
        }
        assert!(
            matches!(
                check(&definitions, SOURCE, limits(), &Control::default()),
                Err(BindingCodecError::InvalidShape(_))
            ),
            "case {case}"
        );
    }
    let control = Control::default();
    with_functions(&control, |functions| {
        control.activate();
        let token = prepare_aggregate_binding_headers(&[], functions, SOURCE, limits()).unwrap();
        assert!(token.as_wire().is_empty());
        assert_eq!(token.facts().allocation_requests_upper_bound, 0);
        assert_eq!(token.facts().request_bytes_upper_bound, 0);
        assert!(token.definition(u32::MAX).unwrap().is_none());
    });
}

#[test]
fn receiving_aggregate_success_and_ordinary_failure_keep_every_original_control_prefix() {
    let definitions = definitions();
    prefixes(
        |control| check(&definitions, SOURCE, limits(), control),
        true,
        true,
    );
    let mut missing = definitions.clone();
    missing[1].intermediate_value_type_id = Some(77);
    prefixes(
        |control| check(&missing, SOURCE, limits(), control),
        false,
        true,
    );
    let mut invalid_state = definitions.clone();
    invalid_state[2].state_format = "valid-prefix|bad".into();
    prefixes(
        |control| check(&invalid_state, SOURCE, limits(), control),
        false,
        true,
    );
    let mut duplicate = definitions.clone();
    duplicate[1].id = duplicate[0].id;
    prefixes(
        |control| check(&duplicate, SOURCE, limits(), control),
        false,
        true,
    );
}

#[test]
fn receiving_aggregate_long_state_and_index_have_actual_quantum_without_new_cap() {
    let definitions = (0..320)
        .rev()
        .map(|id| {
            let mut value = definition(
                id,
                wire::aggregate_phase::Kind::Partial(physical_control_v2::Empty {}),
            );
            value.state_format = "s".repeat(384);
            value
        })
        .collect::<Vec<_>>();
    let mut long_state = definition(
        0,
        wire::aggregate_phase::Kind::Partial(physical_control_v2::Empty {}),
    );
    long_state.state_format = "s".repeat(1024);
    let state_control = Control::default();
    check(&[long_state], SOURCE, limits(), &state_control).unwrap();
    assert!(
        state_control
            .trace
            .lock()
            .unwrap()
            .iter()
            .any(|(_, units)| *units == 256)
    );
    let good = Control::default();
    check(&definitions, SOURCE, limits(), &good).unwrap();
    assert!(
        good.trace
            .lock()
            .unwrap()
            .iter()
            .any(|(_, units)| *units == 256)
    );
    // Keep wide validation finite: sample the first genuine quantum plus
    // entry/tail; small fixtures above cover every callback and all causes.
    let trace = good.trace.lock().unwrap().clone();
    let quantum = trace.iter().position(|(_, units)| *units == 256).unwrap();
    for at in [0, quantum, trace.len() - 1] {
        for cause in CAUSES {
            let control = Control {
                active: AtomicBool::new(false),
                trace: Mutex::new(vec![]),
                stop: Some((at, cause.clone())),
            };
            assert!(
                matches!(check(&definitions, SOURCE, limits(), &control), Err(BindingCodecError::Control(actual)) if actual == cause)
            );
            assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
        }
    }
}

#[test]
fn receiving_aggregate_lookup_keeps_original_control_and_borrowed_source() {
    let definitions = definitions();
    for sought in [0, u32::MAX, 123] {
        prefixes(
            |control| {
                with_functions(control, |functions| {
                    let token = prepare_aggregate_binding_headers(
                        &definitions,
                        functions,
                        SOURCE,
                        limits(),
                    )?;
                    control.activate();
                    let actual = token.definition(sought)?;
                    assert_eq!(actual.is_some(), sought != 123);
                    if let Some(actual) = actual {
                        assert!(std::ptr::eq(
                            actual,
                            definitions.iter().find(|value| value.id == sought).unwrap()
                        ));
                    }
                    Ok(())
                })
            },
            true,
            true,
        );
    }
}

#[test]
fn single_only_headers_require_an_explicit_tag_and_forbid_merge_fields() {
    let control = Control::default();
    let types = types();
    let mut functions = functions();
    functions[1].arguments = vec![wire::FunctionArgumentType {
        kind: Some(wire::function_argument_type::Kind::ValueTypeId(0)),
    }];
    let functions =
        prepare_function_binding_headers(&functions, &types, FUNCTION_SOURCE, limits(), &control)
            .unwrap();
    let single = wire::AggregateBindingDefinition {
        id: 1,
        function_binding_id: Some(0),
        phase: Some(wire::AggregatePhase {
            kind: Some(wire::aggregate_phase::Kind::Single(
                physical_control_v2::Empty {},
            )),
        }),
        state_capability: wire::AggregateStateCapability::SingleOnly as i32,
        ..Default::default()
    };
    let good = [single.clone()];
    let token = prepare_aggregate_binding_headers(&good, &functions, SOURCE, limits()).unwrap();
    assert_eq!(token.facts().type_reference_count, 0);

    for bad in [
        wire::AggregateBindingDefinition {
            state_capability: 0,
            ..single.clone()
        },
        wire::AggregateBindingDefinition {
            state_capability: 99,
            ..single.clone()
        },
        wire::AggregateBindingDefinition {
            intermediate_value_type_id: Some(0),
            ..single.clone()
        },
        wire::AggregateBindingDefinition {
            state_format: "state/v1".into(),
            ..single.clone()
        },
        wire::AggregateBindingDefinition {
            state_argument_contract: 1,
            ..single.clone()
        },
        wire::AggregateBindingDefinition {
            logical_argument_count: 1,
            ..single.clone()
        },
        wire::AggregateBindingDefinition {
            phase: Some(wire::AggregatePhase {
                kind: Some(wire::aggregate_phase::Kind::Partial(
                    physical_control_v2::Empty {},
                )),
            }),
            ..single.clone()
        },
        wire::AggregateBindingDefinition {
            state_capability: wire::AggregateStateCapability::Mergeable as i32,
            logical_argument_count: 1,
            ..single
        },
    ] {
        assert!(prepare_aggregate_binding_headers(&[bad], &functions, SOURCE, limits()).is_err());
    }
}

mod encode;
mod materialize;
mod owner;
