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
use crate::physical_aggregate_binding_v2::{
    self as aggregate,
    testkit::materialize::{four_phases, materialize_in, types, with_sender},
};
use crate::physical_binding_v2::{
    MaterializationModel,
    testkit::{CAUSES, owner::finish},
};

#[test]
fn aggregate_caller_chain_retains_four_phases_full_types_and_actual_namespace_loans() {
    let control = Control::default();
    with_sender(&control, |types, functions, inputs| {
        control.arm(None);
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
        let mut snapshots = Vec::new();
        let encoded = aggregate::encode_aggregate_bindings_in(
            types,
            functions,
            inputs,
            SOURCE,
            limits(),
            &mut |f| {
                snapshots.push(*f);
                Ok(())
            },
            &mut work,
        )
        .unwrap();
        assert_eq!(
            encoded.as_wire().iter().map(|d| d.id).collect::<Vec<_>>(),
            [0, 7, 9, u32::MAX]
        );
        let phases = [
            wire::aggregate_phase::Kind::Partial(Empty {}),
            wire::aggregate_phase::Kind::Intermediate(Empty {}),
            wire::aggregate_phase::Kind::Single(Empty {}),
            wire::aggregate_phase::Kind::Final(Empty {}),
        ];
        for (at, raw) in encoded.as_wire().iter().enumerate() {
            assert_eq!(raw.phase.as_ref().unwrap().kind.as_ref(), Some(&phases[at]));
            assert_eq!(raw.function_binding_id, Some(u32::MAX));
            assert_eq!(raw.intermediate_value_type_id, Some(8));
            assert_eq!(raw.logical_argument_count, 2);
            assert_eq!(raw.state_format, "test/aggregate/state-v1");
            assert_eq!(
                raw.state_argument_contract,
                if at == 0 {
                    novarocks_proto::common::AggregateStateArgumentContract::ValueRootNullabilityIndependent as i32
                } else {
                    novarocks_proto::common::AggregateStateArgumentContract::ExactSignature as i32
                }
            );
            let loan = encoded
                .binding_in(raw.id, &mut |_| Ok(()), &mut work)
                .unwrap()
                .unwrap();
            assert!(std::ptr::eq(loan, inputs[at].source));
            assert_eq!(
                encoded
                    .source_id_in(loan, &mut |_| Ok(()), &mut work)
                    .unwrap(),
                raw.id
            );
        }
        assert!(
            snapshots
                .windows(2)
                .all(|p| p[0].cumulative_work_upper_bound <= p[1].cumulative_work_upper_bound)
        );
        work.finish().unwrap();
    });
    let control = Control::default();
    let raw = four_phases();
    with_receivers(&control, &raw, false, |headers, functions| {
        control.arm(None);
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
        let fresh = aggregate::prepare_aggregate_binding_headers_in(
            &raw,
            headers.functions(),
            AGGREGATE_SOURCE,
            limits(),
            &mut |_| Ok(()),
            &mut work,
        )
        .unwrap();
        let out = materialize_in(&fresh, functions, limits(), &mut |_| Ok(()), &mut work).unwrap();
        assert!(std::ptr::eq(out.headers(), &fresh));
        assert!(std::ptr::eq(out.functions(), functions));
        assert_eq!(
            out.definitions()
                .iter()
                .map(|(id, _)| *id)
                .collect::<Vec<_>>(),
            [u32::MAX, 0, 9, 7]
        );
        for (_, binding) in out.definitions() {
            assert!(binding.function.legacy_metadata.is_none());
        }
        let FunctionArgumentType::Lambda {
            parameter_types,
            result_type,
        } = &out.definitions()[0].1.function.argument_types[1]
        else {
            panic!("Lambda");
        };
        assert_eq!(result_type.logical_type(), ValueLogicalType::LargeInt);
        let DataType::Struct(fields) = &parameter_types[1].data_type() else {
            panic!("Struct");
        };
        let DataType::Struct(original) = &fresh
            .functions()
            .type_table()
            .value_type(u32::MAX)
            .unwrap()
            .data_type()
        else {
            panic!("source Struct");
        };
        assert!(Arc::ptr_eq(&fields[0], &original[0]));
        assert!(fields[0].metadata().as_arc().is_none());
        assert!(fields[0].is_nullable());
        assert!(std::ptr::eq(
            out.definition_in(0, &mut |_| Ok(()), &mut work)
                .unwrap()
                .unwrap(),
            &out.definitions()[1].1
        ));
        work.finish().unwrap();
    });
}

#[test]
fn aggregate_known_root_and_dictionary_requests_precede_pending_late_causes() {
    let control = Control::default();
    let raw = [raw_aggregate(
        0,
        wire::aggregate_phase::Kind::Single(Empty {}),
    )];
    with_receivers(&control, &raw, false, |headers, functions| {
        for pending in [254, 255] {
            for cause in CAUSES {
                control.arm(Some((1, cause)));
                let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
                for _ in 0..pending {
                    work.step().unwrap();
                }
                let mut cap = limits();
                cap.max_allocation_requests = 1;
                assert!(matches!(
                    aggregate::prepare_aggregate_bindings_materialization_in(
                        headers,
                        functions,
                        SOURCE,
                        cap,
                        &mut |_| Ok(()),
                        &mut work
                    ),
                    Err(Error::Control(CompileControlError::ResourceExhausted))
                ));
                assert_eq!(control.trace(), [0]);
            }
        }
        // An immutable type loan adds no request, even when its source was
        // dictionary encoded. Original control still stops the real clone.
        let value = headers.functions().type_table().value_type(8).unwrap();
        assert_eq!(value.data_type(), &DataType::Utf8);
        for cause in CAUSES {
            control.arm(Some((1, cause.clone())));
            let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
            for _ in 0..255 {
                work.step().unwrap();
            }
            let mut model = MaterializationModel::for_composition(1, 0, SOURCE, 0);
            let mut cap = limits();
            cap.max_allocation_requests = 0;
            cap.max_request_bytes = 0;
            let result = model.count_owned_type_clone_in(value, cap, &mut |_| Ok(()), &mut work);
            assert!(matches!(result, Err(Error::Control(actual)) if actual == cause));
            assert_eq!(model.facts.allocation_requests_upper_bound, 0);
            assert_eq!(model.facts.request_bytes_upper_bound, 0);
            assert_eq!(control.trace(), [0, 255]);
        }
    });
}

#[test]
fn aggregate_actual_captured_signature_prefixes_admit_before_completed_lookup() {
    let c = Control::default();
    let raw = four_phases();
    with_receivers(&c, &raw, false, |headers, functions| {
        for cause in CAUSES {
            c.arm(Some((1, cause)));
            let mut work = CompileCheckpoints::try_new(&c, CompilePhase::Decode).unwrap();
            // The original controller identity comparison consumes one step;
            // the matched source must be captured before its next comparison.
            for _ in 0..254 {
                work.step().unwrap();
            }
            let mut seen = 0;
            let result = functions.definition_captured(
                u32::MAX,
                &mut |source, work| {
                    seen += 1;
                    let crate::physical_binding_v2::MaterializedFunctionBinding::Scalar(binding) =
                        source
                    else {
                        panic!("scalar");
                    };
                    let mut model = MaterializationModel::for_composition(1, 0, SOURCE, 0);
                    let mut cap = limits();
                    cap.max_type_references = 0;
                    crate::physical_binding_v2::preflight_scalar_signature_copy_in(
                        binding,
                        &mut model,
                        cap,
                        &mut |_| Ok(()),
                        work,
                    )
                },
                &mut work,
            );
            assert_eq!(seen, 1);
            assert!(matches!(
                result,
                Err(Error::Control(CompileControlError::ResourceExhausted))
            ));
            assert_eq!(c.trace(), [0]);
        }
        let source = functions
            .definitions()
            .iter()
            .find_map(|(_, s)| match s {
                crate::physical_binding_v2::MaterializedFunctionBinding::Scalar(s) => Some(s),
                _ => None,
            })
            .unwrap();
        let equal_foreign = source.clone();
        c.arm(None);
        let mut work = CompileCheckpoints::try_new(&c, CompilePhase::Decode).unwrap();
        let mut bound = 0;
        let receipt = crate::physical_binding_v2::verify_scalar_signature_admitted(
            source,
            &equal_foreign,
            SOURCE,
            limits().max_work,
            &mut |next| {
                assert!(next >= bound);
                bound = next;
                Ok(())
            },
            &mut work,
        )
        .unwrap();
        assert!(receipt.matches());
        assert_eq!(receipt.work_upper_bound(), bound);
        work.finish().unwrap();
        let baseline = c.trace();
        for at in 0..baseline.len() {
            for cause in CAUSES {
                c.arm(Some((at, cause.clone())));
                let mut work = match CompileCheckpoints::try_new(&c, CompilePhase::Decode) {
                    Ok(w) => w,
                    Err(actual) => {
                        assert_eq!(actual, cause);
                        assert_eq!(at, 0);
                        continue;
                    }
                };
                let result = crate::physical_binding_v2::verify_scalar_signature_admitted(
                    source,
                    &equal_foreign,
                    SOURCE,
                    limits().max_work,
                    &mut |_| Ok(()),
                    &mut work,
                )
                .map(|_| ());
                assert!(matches!(finish(result,work),Err(Error::Control(actual)) if actual==cause));
                assert_eq!(c.trace(), baseline[..=at]);
            }
        }
        // The header namespace is original and remains borrowed throughout.
        assert!(std::ptr::eq(functions.headers(), headers.functions()));
    });
}

#[test]
fn aggregate_actual_empty_namespace_invoice_overflow_precedes_pending_control() {
    let control = Control::default();
    let types = types(&control);
    let unlimited = BindingProjectionLimits {
        max_definitions: usize::MAX,
        max_type_references: usize::MAX,
        max_allocation_requests: usize::MAX,
        max_request_bytes: usize::MAX,
        max_coexisting_source_and_request_bytes: usize::MAX,
        max_work: usize::MAX,
    };
    // The genuine empty original header accepts this source invoice: it has
    // no index allocation. Its separately retained token still costs bytes.
    let huge_functions =
        prepare_function_binding_headers(&[], &types, usize::MAX, unlimited, &control).unwrap();
    assert!(matches!(
        huge_functions.retained_invoice_floor(),
        Err(Error::InvalidShape(_))
    ));
    for pending in [254, 255] {
        for cause in CAUSES {
            control.arm(Some((1, cause)));
            let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
            for _ in 0..pending {
                work.step().unwrap();
            }
            let mut admissions = 0;
            let result = aggregate::prepare_aggregate_binding_headers_in(
                &[],
                &huge_functions,
                usize::MAX,
                unlimited,
                &mut |_| {
                    admissions += 1;
                    Ok(())
                },
                &mut work,
            );
            assert!(matches!(
                result,
                Err(Error::Control(CompileControlError::ResourceExhausted))
            ));
            assert_eq!(admissions, 0);
            assert_eq!(control.trace(), [0]);
        }
    }
    control.arm(None);
    assert!(matches!(
        aggregate::prepare_aggregate_binding_headers(&[], &huge_functions, usize::MAX, unlimited,),
        Err(Error::InvalidShape(_))
    ));
    // Build real, separately owned empty function output with a finite invoice.
    control.0.lock().unwrap().active = false;
    let functions_headers =
        prepare_function_binding_headers(&[], &types, FUNCTION_SOURCE, unlimited, &control)
            .unwrap();
    let functions = materialize_function_bindings(
        prepare_function_bindings_materialization(&functions_headers, SOURCE, unlimited).unwrap(),
    )
    .unwrap();
    assert!(functions.retained_output_floor().unwrap() > 0);
    for invoice in [
        usize::MAX,
        usize::MAX - size_of::<PreparedAggregateBindingHeaders<'_, '_>>(),
    ] {
        let headers = aggregate::prepare_aggregate_binding_headers(
            &[],
            &functions_headers,
            invoice,
            unlimited,
        )
        .unwrap();
        if invoice == usize::MAX {
            assert!(matches!(
                headers.retained_invoice_floor(),
                Err(Error::InvalidShape(_))
            ));
        } else {
            assert_eq!(headers.retained_invoice_floor().unwrap(), usize::MAX);
        }
        for pending in [254, 255] {
            for cause in CAUSES {
                control.arm(Some((1, cause)));
                let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
                for _ in 0..pending {
                    work.step().unwrap();
                }
                let mut admissions = 0;
                let result = aggregate::prepare_aggregate_bindings_materialization_in(
                    &headers,
                    &functions,
                    usize::MAX,
                    unlimited,
                    &mut |_| {
                        admissions += 1;
                        Ok(())
                    },
                    &mut work,
                );
                assert!(matches!(
                    result,
                    Err(Error::Control(CompileControlError::ResourceExhausted))
                ));
                assert_eq!(admissions, 0);
                assert_eq!(control.trace(), [0]);
            }
        }
        control.0.lock().unwrap().active = false;
    }
}
