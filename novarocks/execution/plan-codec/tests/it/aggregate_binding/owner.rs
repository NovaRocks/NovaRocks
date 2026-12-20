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

use crate::binding::fixtures::prefixes;
use arrow::datatypes::DataType;
use novarocks_physical_plan::{AggregateBinding, AggregatePhase};
use novarocks_plan_codec::{
    physical_aggregate_binding_v2::{
        self as aggregate,
        testkit::materialize::{
            AGGREGATE_SOURCE, FUNCTION_SOURCE, SOURCE, exact, four_phases, limits, materialize_in,
            raw_aggregate, raw_function, types, under, with_receivers, with_sender,
        },
    },
    physical_binding_v2::{
        BindingCodecError as Error, BindingProjectionLimits, materialize_function_bindings,
        prepare_function_binding_headers, prepare_function_bindings_materialization,
        testkit::{CAUSES, materialize::Control, owner::finish},
    },
};
use novarocks_proto::{physical_control_v2::Empty, physical_package_v2 as wire};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, FunctionArgumentType, FunctionValueType,
};
use std::alloc::Layout;

#[test]
fn aggregate_caller_owned_layout_is_four_requests_six_refs_and_source_once() {
    let control = Control::default();
    let raw = [raw_aggregate(
        0,
        wire::aggregate_phase::Kind::Single(Empty {}),
    )];
    with_receivers(&control, &raw, false, |headers, functions| {
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
        let prepared = aggregate::prepare_aggregate_bindings_materialization_in(
            headers,
            functions,
            SOURCE,
            limits(),
            &mut |_| Ok(()),
            &mut work,
        )
        .unwrap();
        let f = *prepared.facts();
        let request_bytes = 2 * Layout::array::<(u32, AggregateBinding)>(1).unwrap().size()
            + "test/aggregate/state-v1".len()
            + novarocks_scalar_types::AggregateStateFormatId::storage_allocation_layout()
                .unwrap()
                .size();
        assert_eq!(f.definition_count, 1);
        assert_eq!(f.type_reference_count, 6);
        assert_eq!(f.allocation_requests_upper_bound, 4);
        assert_eq!(f.request_bytes_upper_bound, request_bytes);
        assert_eq!(
            f.coexisting_source_and_request_bytes_upper_bound,
            SOURCE + request_bytes
        );
        let out =
            aggregate::materialize_aggregate_bindings_in(prepared, &mut |_| Ok(()), &mut work)
                .unwrap();
        assert_eq!(out.facts().request_bytes_upper_bound, request_bytes);
        work.finish().unwrap();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
        materialize_in(headers, functions, exact(f), &mut |_| Ok(()), &mut work).unwrap();
        work.finish().unwrap();
        for axis in 0..6 {
            let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
            assert!(matches!(
                aggregate::prepare_aggregate_bindings_materialization_in(
                    headers,
                    functions,
                    SOURCE,
                    under(exact(f), axis),
                    &mut |_| Ok(()),
                    &mut work
                ),
                Err(Error::Control(CompileControlError::ResourceExhausted))
            ));
        }
    });
}

fn caller_workflow(
    control: &Control,
    stop: Option<(usize, CompileControlError)>,
    bad: bool,
) -> Result<(), Error> {
    let mut raw = four_phases();
    if bad {
        raw[2].phase = None;
    }
    let definitions = [raw_function(false)];
    let types = types(control);
    let functions =
        prepare_function_binding_headers(&definitions, &types, FUNCTION_SOURCE, limits(), control)?;
    let owned = materialize_function_bindings(prepare_function_bindings_materialization(
        &functions,
        AGGREGATE_SOURCE,
        limits(),
    )?)?;
    control.arm(stop);
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Decode)?;
    let out = (|| {
        let headers = aggregate::prepare_aggregate_binding_headers_in(
            &raw,
            &functions,
            AGGREGATE_SOURCE,
            limits(),
            &mut |_| Ok(()),
            &mut work,
        )?;
        let owned = materialize_in(&headers, &owned, limits(), &mut |_| Ok(()), &mut work)?;
        assert_eq!(owned.definitions().len(), 4);
        owned.definition_in(0, &mut |_| Ok(()), &mut work)?;
        Ok(())
    })();
    finish(out, work)
}
#[test]
fn aggregate_caller_every_success_and_ordinary_callback_preserves_first_cause() {
    prefixes(|c, stop| caller_workflow(c, stop, false), true);
    prefixes(|c, stop| caller_workflow(c, stop, true), false);
    prefixes(
        |c, stop| {
            with_sender(c, |types, functions, inputs| {
                c.arm(stop);
                let mut work = CompileCheckpoints::try_new(c, CompilePhase::Decode)?;
                let out = aggregate::encode_aggregate_bindings_in(
                    types,
                    functions,
                    inputs,
                    SOURCE,
                    limits(),
                    &mut |_| Ok(()),
                    &mut work,
                )
                .map(|_| ());
                finish(out, work)
            })
        },
        true,
    );
    prefixes(
        |c, stop| {
            with_sender(c, |types, functions, inputs| {
                let mut repeated = inputs.to_vec();
                repeated[1].id = repeated[0].id;
                c.arm(stop);
                let mut work = CompileCheckpoints::try_new(c, CompilePhase::Decode)?;
                let out = aggregate::encode_aggregate_bindings_in(
                    types,
                    functions,
                    &repeated,
                    SOURCE,
                    limits(),
                    &mut |_| Ok(()),
                    &mut work,
                )
                .map(|_| ());
                finish(out, work)
            })
        },
        false,
    );
}

#[test]
fn aggregate_foreign_equal_headers_and_replacement_controller_are_not_original_loans() {
    let control = Control::default();
    let raw = four_phases();
    with_receivers(&control, &raw, false, |headers, functions| {
        let foreign_raw = raw.clone();
        let other_functions = prepare_function_binding_headers(
            headers.functions().as_wire(),
            headers.functions().type_table(),
            FUNCTION_SOURCE,
            limits(),
            &control,
        )
        .unwrap();
        let foreign = aggregate::prepare_aggregate_binding_headers(
            &foreign_raw,
            &other_functions,
            AGGREGATE_SOURCE,
            limits(),
        )
        .unwrap();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
        let out = aggregate::prepare_aggregate_bindings_materialization_in(
            &foreign,
            functions,
            SOURCE,
            limits(),
            &mut |_| Ok(()),
            &mut work,
        );
        assert!(matches!(finish(out, work), Err(Error::InvalidShape(_))));
        let replacement = Control::default();
        let mut work = CompileCheckpoints::try_new(&replacement, CompilePhase::Decode).unwrap();
        let out = aggregate::prepare_aggregate_bindings_materialization_in(
            headers,
            functions,
            SOURCE,
            limits(),
            &mut |_| Ok(()),
            &mut work,
        );
        assert!(matches!(finish(out, work), Err(Error::InvalidShape(_))));
    });
    let control = Control::default();
    with_sender(&control, |types, functions, inputs| {
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
        let encoded = aggregate::encode_aggregate_bindings_in(
            types,
            functions,
            inputs,
            SOURCE,
            limits(),
            &mut |_| Ok(()),
            &mut work,
        )
        .unwrap();
        let foreign_equal = inputs[0].source.clone();
        let result = encoded.source_id_in(&foreign_equal, &mut |_| Ok(()), &mut work);
        assert!(matches!(
            finish(result, work),
            Err(Error::InvalidShape(
                "aggregate signature is not an original emitted source"
            ))
        ));
    });
}

#[test]
fn aggregate_wide_real_signature_copies_preserve_order_and_sampled_prefixes() {
    fn wide(c: &Control, stop: Option<(usize, CompileControlError)>) -> Result<(), Error> {
        let raw = [wire::AggregateBindingDefinition {
            logical_argument_count: 320,
            ..raw_aggregate(u32::MAX, wire::aggregate_phase::Kind::Partial(Empty {}))
        }];
        with_receivers(c, &raw, true, |headers, functions| {
            c.arm(stop);
            let mut work = CompileCheckpoints::try_new(c, CompilePhase::Decode)?;
            let out = (|| {
                let out = materialize_in(
                    headers,
                    functions,
                    BindingProjectionLimits {
                        max_type_references: 200_000,
                        max_allocation_requests: 200_000,
                        max_request_bytes: 64 * 1024 * 1024,
                        max_coexisting_source_and_request_bytes: 128 * 1024 * 1024,
                        max_work: usize::MAX,
                        ..limits()
                    },
                    &mut |_| Ok(()),
                    &mut work,
                )?;
                assert_eq!(out.definitions().len(), 1);
                for (id, binding) in out.definitions() {
                    assert_eq!(*id, u32::MAX);
                    assert_eq!(binding.phase, AggregatePhase::Partial);
                    assert_eq!(binding.function.argument_types.len(), 320);
                    assert!(binding.function.argument_types.iter().all(|t| matches!(t, FunctionArgumentType::Value(v) if *v == FunctionValueType::new(DataType::Int64,false))));
                }
                Ok(())
            })();
            finish(out, work)
        })
    }
    let c = Control::default();
    wide(&c, None).unwrap();
    let trace = c.trace();
    // This checks actual owned count loops, not an assumption about opaque
    // Arrow cloning. Emission has more frequent genuine library flushes.
    let quantum = trace
        .iter()
        .position(|n| *n == 256)
        .expect("actual argument count quantum");
    for at in [0, quantum, trace.len() / 2, trace.len() - 1] {
        for cause in CAUSES {
            let c = Control::default();
            assert!(
                matches!(wide(&c,Some((at,cause.clone()))),Err(Error::Control(actual)) if actual == cause)
            );
            assert_eq!(c.trace(), trace[..=at]);
        }
    }
}

#[test]
fn aggregate_sender_and_header_six_axes_replay_exact_and_refuse_one_under() {
    let c = Control::default();
    with_sender(&c, |types, functions, inputs| {
        let mut work = CompileCheckpoints::try_new(&c, CompilePhase::Decode).unwrap();
        let encoded = aggregate::encode_aggregate_bindings_in(
            types,
            functions,
            inputs,
            SOURCE,
            limits(),
            &mut |_| Ok(()),
            &mut work,
        )
        .unwrap();
        let f = *encoded.facts();
        // Four distinct state strings and one original root Vec. Each state
        // occurrence is copied, even though all strings have equal content.
        assert_eq!(f.definition_count, 4);
        assert_eq!(f.type_reference_count, 4);
        assert_eq!(f.allocation_requests_upper_bound, 5);
        assert_eq!(
            f.request_bytes_upper_bound,
            Layout::array::<wire::AggregateBindingDefinition>(4)
                .unwrap()
                .size()
                + 4 * "test/aggregate/state-v1".len()
        );
        assert_eq!(
            f.coexisting_source_and_request_bytes_upper_bound,
            SOURCE + f.request_bytes_upper_bound
        );
        aggregate::encode_aggregate_bindings_in(
            types,
            functions,
            inputs,
            SOURCE,
            exact(f),
            &mut |_| Ok(()),
            &mut work,
        )
        .unwrap();
        work.finish().unwrap();
        for axis in 0..6 {
            let mut work = CompileCheckpoints::try_new(&c, CompilePhase::Decode).unwrap();
            let result = aggregate::encode_aggregate_bindings_in(
                types,
                functions,
                inputs,
                SOURCE,
                under(exact(f), axis),
                &mut |_| Ok(()),
                &mut work,
            );
            assert!(matches!(
                result,
                Err(Error::Control(CompileControlError::ResourceExhausted))
            ));
        }
    });
    let c = Control::default();
    let raw = four_phases();
    with_receivers(&c, &raw, false, |headers, _| {
        let mut work = CompileCheckpoints::try_new(&c, CompilePhase::Decode).unwrap();
        let fresh = aggregate::prepare_aggregate_binding_headers_in(
            &raw,
            headers.functions(),
            AGGREGATE_SOURCE,
            limits(),
            &mut |_| Ok(()),
            &mut work,
        )
        .unwrap();
        let f = *fresh.facts();
        assert_eq!(f.definition_count, 4);
        assert_eq!(f.type_reference_count, 4);
        assert_eq!(f.allocation_requests_upper_bound, 1);
        assert_eq!(
            f.request_bytes_upper_bound,
            Layout::array::<usize>(4).unwrap().size()
        );
        aggregate::prepare_aggregate_binding_headers_in(
            &raw,
            headers.functions(),
            AGGREGATE_SOURCE,
            exact(f),
            &mut |_| Ok(()),
            &mut work,
        )
        .unwrap();
        work.finish().unwrap();
        for axis in 0..6 {
            let mut work = CompileCheckpoints::try_new(&c, CompilePhase::Decode).unwrap();
            assert!(matches!(
                aggregate::prepare_aggregate_binding_headers_in(
                    &raw,
                    headers.functions(),
                    AGGREGATE_SOURCE,
                    under(exact(f), axis),
                    &mut |_| Ok(()),
                    &mut work
                ),
                Err(Error::Control(CompileControlError::ResourceExhausted))
            ));
        }
    });
}
