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

use super::*;
use crate::physical_aggregate_binding_v2::testkit::{
    Control, SOURCE, definitions, prefixes, with_functions,
};
use crate::physical_binding_v2::testkit::limits;

#[test]
fn receiving_aggregate_six_envelopes_exact_bounds_and_capacity_source_floor() {
    let definitions = definitions();
    let control = Control::default();
    with_functions(&control, |functions| {
        control.activate();
        let facts = *prepare_aggregate_binding_headers(&definitions, functions, SOURCE, limits())
            .unwrap()
            .facts();
        let exact = BindingProjectionLimits {
            max_definitions: facts.definition_count,
            max_type_references: facts.type_reference_count,
            max_request_bytes: facts.request_bytes_upper_bound,
            max_allocation_requests: facts.allocation_requests_upper_bound,
            max_coexisting_source_and_request_bytes: facts
                .coexisting_source_and_request_bytes_upper_bound,
            max_work: facts.cumulative_work_upper_bound,
        };
        prepare_aggregate_binding_headers(&definitions, functions, SOURCE, exact).unwrap();
        for field in 0..6 {
            let mut smaller = exact;
            match field {
                0 => smaller.max_definitions -= 1,
                1 => smaller.max_type_references -= 1,
                2 => smaller.max_request_bytes -= 1,
                3 => smaller.max_allocation_requests -= 1,
                4 => smaller.max_coexisting_source_and_request_bytes -= 1,
                5 => smaller.max_work -= 1,
                _ => unreachable!(),
            }
            assert!(
                matches!(
                    prepare_aggregate_binding_headers(&definitions, functions, SOURCE, smaller),
                    Err(BindingCodecError::InvalidShape(_))
                ),
                "envelope {field}"
            );
        }
        let mut spare = definitions.clone();
        spare[0].state_format.reserve_exact(4096);
        let roots = bytes::<wire::AggregateBindingDefinition>(spare.len()).unwrap();
        let visible = spare
            .iter()
            .map(|value| value.state_format.len())
            .sum::<usize>();
        let insufficient = functions.retained_invoice_floor().unwrap() + roots + visible;
        assert!(matches!(
            prepare_aggregate_binding_headers(&spare, functions, insufficient, limits()),
            Err(BindingCodecError::InvalidShape(_))
        ));
        let full = functions.retained_invoice_floor().unwrap()
            + roots
            + spare
                .iter()
                .map(|value| value.state_format.capacity())
                .sum::<usize>();
        prepare_aggregate_binding_headers(&spare, functions, full, limits()).unwrap();
        assert!(matches!(
            add(usize::MAX, 1),
            Err(BindingCodecError::InvalidShape(_))
        ));
        assert!(matches!(
            bytes::<usize>(usize::MAX),
            Err(BindingCodecError::InvalidShape(_))
        ));
    });
}

#[test]
fn receiving_aggregate_retained_floor_preserves_whole_invoice_and_actual_index_only_once() {
    let mut definitions = definitions();
    // A large original String capacity is already in the supplied invoice,
    // not recreated or charged again by the receiving loan.
    definitions[0].state_format.reserve_exact(4096);
    let control = Control::default();
    with_functions(&control, |functions| {
        let low =
            prepare_aggregate_binding_headers(&definitions, functions, SOURCE, limits()).unwrap();
        let high =
            prepare_aggregate_binding_headers(&definitions, functions, SOURCE + 8192, limits())
                .unwrap();
        assert!(std::ptr::eq(low.as_wire(), definitions.as_slice()));
        assert!(std::ptr::eq(low.functions(), functions));
        assert!(std::ptr::eq(
            low.original_control(),
            &control as &dyn PureCompileControl
        ));
        assert_eq!(
            low.index.backing_bytes().unwrap(),
            high.index.backing_bytes().unwrap()
        );
        let low_floor = low.retained_invoice_floor().unwrap();
        let high_floor = high.retained_invoice_floor().unwrap();
        assert_eq!(high_floor - low_floor, 8192);
        // Inspect the real receiving allocation capacity, never assume that
        // requested count equals allocator-retained capacity.
        assert_eq!(
            low_floor - SOURCE,
            std::mem::size_of_val(&low) + low.index.backing_bytes().unwrap()
        );
        assert!(low_floor < SOURCE + functions.retained_invoice_floor().unwrap());
        assert_eq!(definitions[0].state_format, "aggregate/state-v1");
        let empty = prepare_aggregate_binding_headers(&[], functions, SOURCE, limits()).unwrap();
        assert_eq!(empty.index.backing_bytes().unwrap(), 0);
        assert_eq!(
            empty.retained_invoice_floor().unwrap(),
            SOURCE + std::mem::size_of_val(&empty)
        );
    });
}

#[test]
fn receiving_aggregate_retained_floor_overflow_is_explicit_without_control_replay() {
    let definitions = definitions();
    let control = Control::default();
    with_functions(&control, |functions| {
        let source = usize::MAX - bytes::<usize>(definitions.len()).unwrap();
        let token = prepare_aggregate_binding_headers(
            &definitions,
            functions,
            source,
            BindingProjectionLimits {
                max_coexisting_source_and_request_bytes: usize::MAX,
                ..limits()
            },
        )
        .unwrap();
        control.activate();
        assert!(matches!(
            token.retained_invoice_floor(),
            Err(BindingCodecError::InvalidShape(
                "aggregate header arithmetic overflow"
            ))
        ));
        assert!(control.trace.lock().unwrap().is_empty());
        assert!(std::ptr::eq(
            token.definition(0).unwrap().unwrap(),
            &definitions[1]
        ));
    });
}

fn observed_lookup(
    token: &PreparedAggregateBindingHeaders<'_, '_>,
    sought: u32,
) -> Result<Option<u32>, BindingCodecError> {
    let mut work = CompileCheckpoints::try_new(token.original_control(), CompilePhase::Decode)?;
    let result = token.definition_observed(sought, &mut work)?;
    work.finish()?;
    Ok(result.map(|definition| definition.id))
}

#[test]
fn receiving_aggregate_observed_lookup_matches_public_trace_and_original_prefixes() {
    let definitions = definitions();
    for sought in [0, u32::MAX, 123] {
        let public_control = Control::default();
        with_functions(&public_control, |functions| {
            let token =
                prepare_aggregate_binding_headers(&definitions, functions, SOURCE, limits())
                    .unwrap();
            public_control.activate();
            assert_eq!(
                token
                    .definition(sought)
                    .unwrap()
                    .map(|definition| definition.id),
                (sought != 123).then_some(sought)
            );
        });
        let observed_control = Control::default();
        with_functions(&observed_control, |functions| {
            let token =
                prepare_aggregate_binding_headers(&definitions, functions, SOURCE, limits())
                    .unwrap();
            observed_control.activate();
            assert_eq!(
                observed_lookup(&token, sought).unwrap(),
                (sought != 123).then_some(sought)
            );
        });
        assert_eq!(
            *public_control.trace.lock().unwrap(),
            *observed_control.trace.lock().unwrap()
        );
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
                    let mut work = CompileCheckpoints::try_new(
                        token.original_control(),
                        CompilePhase::Decode,
                    )?;
                    let actual = token.definition_observed(sought, &mut work)?;
                    if let Some(actual) = actual {
                        assert!(std::ptr::eq(
                            actual,
                            definitions
                                .iter()
                                .find(|definition| definition.id == sought)
                                .unwrap()
                        ));
                    }
                    work.finish()?;
                    Ok(())
                })
            },
            true,
            true,
        );
    }
}

#[test]
fn receiving_aggregate_repeated_lookup_uses_one_caller_scope_and_actual_quantum() {
    let definitions = definitions();
    let call = |control: &Control| {
        with_functions(control, |functions| {
            let token =
                prepare_aggregate_binding_headers(&definitions, functions, SOURCE, limits())?;
            control.activate();
            let mut work =
                CompileCheckpoints::try_new(token.original_control(), CompilePhase::Decode)?;
            for id in [0, u32::MAX, 123].into_iter().cycle().take(320) {
                let actual = token.definition_observed(id, &mut work)?;
                assert_eq!(actual.is_some(), id != 123);
            }
            work.finish()?;
            Ok(())
        })
    };
    let control = Control::default();
    call(&control).unwrap();
    let trace = control.trace.lock().unwrap().clone();
    assert_eq!(trace[0], (CompilePhase::Decode, 0));
    assert_eq!(trace.iter().filter(|(_, units)| *units == 0).count(), 1);
    assert!(trace.iter().any(|(_, units)| *units == 256));
    // Wide selection is sampled; small public/observed lookups above replay
    // every actual callback for all original causes.
    prefixes(call, true, false);
}
