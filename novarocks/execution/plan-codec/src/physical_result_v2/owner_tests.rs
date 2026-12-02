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

fn caller_encode(
    input: Option<&p::ResultPort>,
    ids: &[u32],
    values: &EncodedValues<'_, '_, '_>,
    l: NodeProjectionLimits,
    parent: &mut NodeAdmit<'_>,
    c: &Control,
) -> Result<(Option<wire::ResultPort>, NodeProjectionFacts), Error> {
    let mut work = CompileCheckpoints::try_new(c, CompilePhase::Encode)?;
    let result = prepare_result_encode_in(input, ids, values, SOURCE, l, parent, &mut work)
        .and_then(|prepared| prepared.emit_in(parent, &mut work));
    finish(work, result)
}
fn caller_decode(
    input: Option<&wire::ResultPort>,
    values: &DecodedValues<'_, '_, '_>,
    l: NodeProjectionLimits,
    parent: &mut NodeAdmit<'_>,
    c: &Control,
) -> Result<(Option<p::ResultPort>, NodeProjectionFacts), Error> {
    let mut work = CompileCheckpoints::try_new(c, CompilePhase::Decode)?;
    let result = prepare_result_decode_in(input, values, SOURCE, l, parent, &mut work)
        .and_then(|prepared| prepared.emit_in(parent, &mut work));
    finish(work, result)
}
fn snapshot_fits(f: &NodeProjectionFacts, ceiling: NodeProjectionFacts) {
    assert!(f.input_node_count <= ceiling.input_node_count);
    assert!(f.value_reference_count <= ceiling.value_reference_count);
    assert!(f.list_item_count <= ceiling.list_item_count);
    assert!(f.allocation_requests_upper_bound <= ceiling.allocation_requests_upper_bound);
    assert!(f.allocation_request_bytes_upper_bound <= ceiling.allocation_request_bytes_upper_bound);
    assert!(
        f.coexisting_source_and_request_bytes_upper_bound
            <= ceiling.coexisting_source_and_request_bytes_upper_bound
    );
    assert!(f.cumulative_work_upper_bound <= ceiling.cumulative_work_upper_bound);
}
#[test]
fn caller_result_independent_wire_and_exact_snapshot_replay_keep_sparse_repeats() {
    let fixture = Fixture::new();
    let c = Control::default();
    fixture.with_tokens(&c, |values, read| {
        let input = fixture.result();
        c.arm(None);
        let plain = encode(Some(&input), &[0, 7, 0], values, SOURCE, limits(), &c).unwrap();
        c.arm(None);
        let mut snapshots = Vec::new();
        let encoded = caller_encode(
            Some(&input),
            &[0, 7, 0],
            values,
            limits(),
            &mut |f| {
                snapshots.push(*f);
                Ok(())
            },
            &c,
        )
        .unwrap();
        assert_eq!(encoded.0, Some(expected()));
        assert_eq!(encoded, plain);
        assert_eq!(snapshots.last(), Some(&encoded.1));
        for f in &snapshots {
            snapshot_fits(f, encoded.1);
        }
        assert_eq!(c.trace().first(), Some(&(CompilePhase::Encode, 0)));
        c.arm(None);
        assert_eq!(
            caller_encode(
                Some(&input),
                &[0, 7, 0],
                values,
                exact_limits(encoded.1),
                &mut |f| {
                    snapshot_fits(f, encoded.1);
                    Ok(())
                },
                &c
            )
            .unwrap(),
            encoded
        );
        c.arm(None);
        let plain = decode(encoded.0.as_ref(), read, SOURCE, limits(), &c).unwrap();
        c.arm(None);
        snapshots.clear();
        let decoded = caller_decode(
            encoded.0.as_ref(),
            read,
            limits(),
            &mut |f| {
                snapshots.push(*f);
                Ok(())
            },
            &c,
        )
        .unwrap();
        assert_eq!(decoded.0, Some(input));
        assert_eq!(decoded, plain);
        assert_eq!(snapshots.last(), Some(&decoded.1));
        for f in &snapshots {
            snapshot_fits(f, decoded.1);
        }
        c.arm(None);
        assert_eq!(
            caller_decode(
                encoded.0.as_ref(),
                read,
                exact_limits(decoded.1),
                &mut |f| {
                    snapshot_fits(f, decoded.1);
                    Ok(())
                },
                &c
            )
            .unwrap(),
            decoded
        );
    });
}
#[test]
fn caller_result_none_empty_and_nominal_dictionary_roots_keep_distinct_values() {
    let fixture = Fixture::new();
    let c = Control::default();
    fixture.with_tokens(&c, |values, read| {
        c.arm(None);
        let absent = caller_encode(None, &[], values, limits(), &mut |_| Ok(()), &c).unwrap();
        assert!(absent.0.is_none());
        assert!(
            caller_decode(None, read, limits(), &mut |_| Ok(()), &c)
                .unwrap()
                .0
                .is_none()
        );
        let empty = p::ResultPort {
            scalar_schema: None,
            fragment: p::FragmentId::new(0),
            output: p::OutputPort {
                node: p::NodeId::new(0),
                columns: Box::default(),
            },
            fields: Box::default(),
        };
        let empty_wire = caller_encode(Some(&empty), &[], values, limits(), &mut |_| Ok(()), &c)
            .unwrap()
            .0;
        assert!(empty_wire.is_some());
        assert_eq!(
            caller_decode(empty_wire.as_ref(), read, limits(), &mut |_| Ok(()), &c)
                .unwrap()
                .0,
            Some(empty)
        );
        for id in [7, 9, u32::MAX] {
            let input = fixture.single(id);
            let encoded =
                caller_encode(Some(&input), &[id], values, limits(), &mut |_| Ok(()), &c).unwrap();
            let decoded =
                caller_decode(encoded.0.as_ref(), read, limits(), &mut |_| Ok(()), &c).unwrap();
            assert_eq!(decoded.0, Some(input));
            // Borrowing complete immutable type backing creates no Dict boxes.
            let dictionary_bytes = 0;
            let roots = 2 * Layout::array::<p::ValueId>(1).unwrap().size()
                + 2 * Layout::array::<p::ResultField>(1).unwrap().size();
            // The already validated complete type is a shared immutable loan.
            assert_eq!(
                decoded.1.allocation_request_bytes_upper_bound,
                roots + 2 * "value".len() + dictionary_bytes
            );
            c.arm(None);
            assert_eq!(
                caller_decode(
                    encoded.0.as_ref(),
                    read,
                    exact_limits(decoded.1),
                    &mut |f| {
                        snapshot_fits(f, decoded.1);
                        Ok(())
                    },
                    &c
                )
                .unwrap(),
                decoded
            );
        }
    });
}
#[test]
fn caller_result_known_root_requests_refuse_before_pending_quantum_and_late_cause() {
    let fixture = Fixture::new();
    let c = Control::default();
    fixture.with_tokens(&c, |values, read| {
        let input = fixture.result();
        let raw = expected();
        let encode_bytes = Layout::array::<u32>(3).unwrap().size()
            + Layout::array::<wire::ResultField>(3).unwrap().size();
        let decode_bytes = 2
            * (Layout::array::<p::ValueId>(3).unwrap().size()
                + Layout::array::<p::ResultField>(3).unwrap().size());
        assert!(encode_bytes > 1 && decode_bytes > 1);
        for pending in [0, 254, 255] {
            for cause in CAUSES {
                for decode in [false, true] {
                    c.arm(Some((1, cause.clone())));
                    let phase = if decode {
                        CompilePhase::Decode
                    } else {
                        CompilePhase::Encode
                    };
                    let mut work = CompileCheckpoints::try_new(&c, phase).unwrap();
                    for _ in 0..pending {
                        work.step().unwrap();
                    }
                    let bytes = if decode { decode_bytes } else { encode_bytes };
                    let mut calls = 0;
                    let mut parent = |f: &NodeProjectionFacts| {
                        calls += 1;
                        assert_eq!(f.allocation_request_bytes_upper_bound, bytes);
                        assert_eq!(
                            f.coexisting_source_and_request_bytes_upper_bound,
                            SOURCE + bytes
                        );
                        if f.allocation_request_bytes_upper_bound > bytes - 1 {
                            Err(CompileControlError::ResourceExhausted)
                        } else {
                            Ok(())
                        }
                    };
                    let result = if decode {
                        prepare_result_decode_in(
                            Some(&raw),
                            read,
                            SOURCE,
                            limits(),
                            &mut parent,
                            &mut work,
                        )
                        .map(|_| ())
                    } else {
                        prepare_result_encode_in(
                            Some(&input),
                            &[0, 7, 0],
                            values,
                            SOURCE,
                            limits(),
                            &mut parent,
                            &mut work,
                        )
                        .map(|_| ())
                    };
                    control_error(finish(work, result), CompileControlError::ResourceExhausted);
                    assert_eq!(calls, 1);
                    assert_eq!(c.trace(), [(phase, 0)]);
                }
            }
        }
    });
}
#[test]
fn caller_result_actual_name_request_gate_precedes_completed_lookup() {
    let fixture = Fixture::new();
    let c = Control::default();
    fixture.with_tokens(&c, |values, read| {
        let input = fixture.single(u32::MAX);
        c.arm(None);
        let raw = caller_encode(
            Some(&input),
            &[u32::MAX],
            values,
            limits(),
            &mut |_| Ok(()),
            &c,
        )
        .unwrap()
        .0
        .unwrap();
        let roots = 2
            * (Layout::array::<p::ValueId>(1).unwrap().size()
                + Layout::array::<p::ResultField>(1).unwrap().size());
        let known = roots + 2 * "value".len();
        let mut cut = None;
        c.arm(None);
        caller_decode(
            Some(&raw),
            read,
            limits(),
            &mut |f| {
                if f.allocation_request_bytes_upper_bound == known && cut.is_none() {
                    cut = Some(c.trace());
                }
                Ok(())
            },
            &c,
        )
        .unwrap();
        let prefix = cut.unwrap();
        assert!(!prefix.is_empty());
        for cause in CAUSES {
            c.arm(Some((prefix.len(), cause)));
            let result = caller_decode(
                Some(&raw),
                read,
                limits(),
                &mut |f| {
                    if f.allocation_request_bytes_upper_bound > known - 1 {
                        Err(CompileControlError::ResourceExhausted)
                    } else {
                        Ok(())
                    }
                },
                &c,
            );
            control_error(result, CompileControlError::ResourceExhausted);
            assert_eq!(c.trace(), prefix);
        }
    });
}
#[test]
fn caller_result_every_actual_small_callback_and_emit_parent_refusal_keep_first_cause() {
    let fixture = Fixture::new();
    let c = Control::default();
    fixture.with_tokens(&c, |values, read| {
        let input = fixture.single(0);
        c.arm(None);
        let raw = caller_encode(Some(&input), &[0], values, limits(), &mut |_| Ok(()), &c)
            .unwrap()
            .0
            .unwrap();
        for ordinary in [false, true] {
            let mut input = input.clone();
            let mut raw = raw.clone();
            if ordinary {
                input.fields[0].value = p::ValueId::new(42);
                raw.fields[0].value_id = Some(42);
            }
            for decode in [false, true] {
                let invoke = || {
                    if decode {
                        caller_decode(Some(&raw), read, limits(), &mut |_| Ok(()), &c).map(|_| ())
                    } else {
                        caller_encode(Some(&input), &[0], values, limits(), &mut |_| Ok(()), &c)
                            .map(|_| ())
                    }
                };
                c.arm(None);
                let baseline = invoke();
                if ordinary {
                    assert!(matches!(baseline, Err(Error::InvalidShape(_))));
                } else {
                    baseline.unwrap();
                }
                let trace = c.trace();
                assert!(trace.len() > 1);
                for at in 0..trace.len() {
                    for cause in CAUSES {
                        c.arm(Some((at, cause.clone())));
                        control_error(invoke(), cause);
                        assert_eq!(c.trace(), trace[..=at]);
                    }
                }
            }
        }
        c.arm(None);
        let mut work = CompileCheckpoints::try_new(&c, CompilePhase::Encode).unwrap();
        let prepared = prepare_result_encode_in(
            Some(&input),
            &[0],
            values,
            SOURCE,
            limits(),
            &mut |_| Ok(()),
            &mut work,
        )
        .unwrap();
        let before = c.trace();
        control_error(
            prepared.emit_in(&mut |_| Err(CompileControlError::Cancelled), &mut work),
            CompileControlError::Cancelled,
        );
        assert_eq!(c.trace(), before);
        c.arm(None);
        let mut work = CompileCheckpoints::try_new(&c, CompilePhase::Decode).unwrap();
        let prepared = prepare_result_decode_in(
            Some(&raw),
            read,
            SOURCE,
            limits(),
            &mut |_| Ok(()),
            &mut work,
        )
        .unwrap();
        let before = c.trace();
        control_error(
            prepared.emit_in(
                &mut |_| Err(CompileControlError::DeadlineExceeded),
                &mut work,
            ),
            CompileControlError::DeadlineExceeded,
        );
        assert_eq!(c.trace(), before);
    });
}
#[test]
fn caller_result_foreign_controller_refuses_before_parent_or_namespace_observation() {
    let fixture = Fixture::new();
    let c = Control::default();
    let foreign = Control::default();
    fixture.with_tokens(&c, |values, read| {
        let input = fixture.result();
        let raw = expected();
        c.arm(None);
        foreign.arm(None);
        let mut work = CompileCheckpoints::try_new(&foreign, CompilePhase::Encode).unwrap();
        assert!(matches!(
            prepare_result_encode_in(
                Some(&input),
                &[0, 7, 0],
                values,
                SOURCE,
                limits(),
                &mut |_| panic!("foreign parent reached"),
                &mut work
            ),
            Err(Error::InvalidShape(_))
        ));
        assert!(c.trace().is_empty());
        assert_eq!(foreign.trace(), [(CompilePhase::Encode, 0)]);
        c.arm(None);
        let mut work = CompileCheckpoints::try_new(&c, CompilePhase::Decode).unwrap();
        let prepared = prepare_result_decode_in(
            Some(&raw),
            read,
            SOURCE,
            limits(),
            &mut |_| Ok(()),
            &mut work,
        )
        .unwrap();
        let before = c.trace();
        let mut other = CompileCheckpoints::try_new(&foreign, CompilePhase::Decode).unwrap();
        assert!(matches!(
            prepared.emit_in(
                &mut |_| panic!("foreign emitter parent reached"),
                &mut other
            ),
            Err(Error::InvalidShape(_))
        ));
        assert_eq!(c.trace(), before);
    });
}

#[test]
fn caller_result_wide_actual_text_copy_keeps_quantum_and_sampled_first_causes() {
    let fixture = Fixture::new();
    let c = Control::default();
    fixture.with_tokens(&c, |values, read| {
        let mut input = fixture.single(0);
        input.fields[0].name = "中\0".repeat(320).into_boxed_str();
        c.arm(None);
        let encoded =
            caller_encode(Some(&input), &[0], values, limits(), &mut |_| Ok(()), &c).unwrap();
        let raw = encoded.0.unwrap();
        assert_eq!(
            raw.fields[0].name.as_bytes(),
            input.fields[0].name.as_bytes()
        );
        for decode in [false, true] {
            let invoke = || {
                if decode {
                    caller_decode(Some(&raw), read, limits(), &mut |_| Ok(()), &c).map(|result| {
                        assert_eq!(result.0, Some(input.clone()));
                    })
                } else {
                    caller_encode(Some(&input), &[0], values, limits(), &mut |_| Ok(()), &c).map(
                        |result| {
                            assert_eq!(result.0, Some(raw.clone()));
                        },
                    )
                }
            };
            c.arm(None);
            invoke().unwrap();
            let trace = c.trace();
            assert!(trace.iter().any(|(_, units)| *units == 256));
            let quantum = trace.iter().position(|(_, units)| *units == 256).unwrap();
            for at in [0, 1, quantum, trace.len() / 2, trace.len() - 1] {
                for cause in CAUSES {
                    c.arm(Some((at, cause.clone())));
                    control_error(invoke(), cause);
                    assert_eq!(c.trace(), trace[..=at]);
                }
            }
        }
    });
}

#[test]
fn caller_result_source_request_overflow_and_real_comparison_work_keep_first_cause() {
    let fixture = Fixture::new();
    let c = Control::default();
    fixture.with_tokens(&c, |values, read| {
        let input = fixture.single(0);
        c.arm(None);
        let encoded =
            caller_encode(Some(&input), &[0], values, limits(), &mut |_| Ok(()), &c).unwrap();
        let raw = encoded.0.as_ref().unwrap();
        c.arm(None);
        let decoded = caller_decode(Some(raw), read, limits(), &mut |_| Ok(()), &c).unwrap();
        let mut unbounded = limits();
        unbounded.max_input_nodes = usize::MAX;
        unbounded.max_value_references = usize::MAX;
        unbounded.max_list_items = usize::MAX;
        unbounded.max_allocation_requests = usize::MAX;
        unbounded.max_allocation_request_bytes = usize::MAX;
        unbounded.max_coexisting_source_and_request_bytes = usize::MAX;
        unbounded.max_work = usize::MAX;
        let ty = &input.fields[0].ty;
        let comparison_prefix =
            crate::borrowed_type_resources::type_binding_prefix_work_upper_bound(ty, ty, SOURCE)
                .unwrap()
                .work_upper_bound();
        for decode in [false, true] {
            let requested = if decode {
                2 * (Layout::array::<p::ValueId>(1).unwrap().size()
                    + Layout::array::<p::ResultField>(1).unwrap().size()
                    + "value".len())
            } else {
                Layout::array::<u32>(1).unwrap().size()
                    + Layout::array::<wire::ResultField>(1).unwrap().size()
                    + "value".len()
            };
            let facts = if decode { decoded.1 } else { encoded.1 };
            assert_eq!(facts.allocation_request_bytes_upper_bound, requested);
            let phase = if decode {
                CompilePhase::Decode
            } else {
                CompilePhase::Encode
            };
            // A real source + constructor request sum has a one-byte overflow.
            // Huge source custody alone cannot invent comparison work.
            for overflow in [false, true] {
                let source = usize::MAX - requested + usize::from(overflow);
                assert_eq!(
                    crate::borrowed_type_resources::type_binding_prefix_work_upper_bound(
                        ty, ty, source
                    )
                    .unwrap()
                    .work_upper_bound(),
                    comparison_prefix
                );
                let invoke = || {
                    let mut work = CompileCheckpoints::try_new(&c, phase)?;
                    let mut parent = |_: &NodeProjectionFacts| Ok(());
                    let result = if decode {
                        prepare_result_decode_in(
                            Some(raw),
                            read,
                            source,
                            unbounded,
                            &mut parent,
                            &mut work,
                        )
                        .map(|_| ())
                    } else {
                        prepare_result_encode_in(
                            Some(&input),
                            &[0],
                            values,
                            source,
                            unbounded,
                            &mut parent,
                            &mut work,
                        )
                        .map(|_| ())
                    };
                    let before = c.trace();
                    let result = finish(work, result);
                    if overflow {
                        assert_eq!(c.trace(), before, "numeric refusal has no ordinary footer");
                    }
                    result
                };
                c.arm(None);
                if !overflow {
                    invoke().unwrap();
                    continue;
                }
                control_error(invoke(), CompileControlError::ResourceExhausted);
                let trace = c.trace();
                for cause in CAUSES {
                    c.arm(Some((trace.len(), cause)));
                    control_error(invoke(), CompileControlError::ResourceExhausted);
                    assert_eq!(c.trace(), trace);
                }
            }
        }
        // Both the initial scratch prefix and subsequent actual TypeNode/
        // comparison work have meaningful limits. They use the sole borrowed
        // author with the original meter, independent of source byte count.
        for maximum in [comparison_prefix - 1, comparison_prefix] {
            let invoke = || {
                let mut work = CompileCheckpoints::try_new(&c, CompilePhase::Decode).unwrap();
                let result = crate::borrowed_type_resources::preflight_type_binding_admitted_in(
                    ty,
                    ty,
                    SOURCE,
                    maximum,
                    &mut |_| Ok::<_, physical_type_v2::TypeCodecError>(()),
                    &mut work,
                );
                assert!(matches!(
                    result,
                    Err(physical_type_v2::TypeCodecError::Control(
                        CompileControlError::ResourceExhausted
                    ))
                ));
                // A direct primary refusal does not receive a finish footer.
            };
            c.arm(None);
            invoke();
            let trace = c.trace();
            for cause in CAUSES {
                c.arm(Some((trace.len(), cause)));
                invoke();
                assert_eq!(c.trace(), trace);
            }
        }
    });
}

#[test]
fn caller_result_single_semantic_scalar_source_roundtrips_both_explicit_states() {
    let fixture = Fixture::new();
    let c = Control::default();
    // This fixture also admits the existing complete root schema profile.
    let root_bytes = crate::physical_fragment_envelope_v2::root_projection_request_bytes().unwrap();
    let mut scalar_limits = limits();
    scalar_limits.max_allocation_request_bytes += root_bytes;
    scalar_limits.max_coexisting_source_and_request_bytes += root_bytes;
    fixture.with_tokens(&c, |values, read| {
        for slot in [None, Some(37)] {
            let semantic = novarocks_result_types::ScalarSchema::try_new(
                novarocks_result_types::ScalarField {
                    value_type: novarocks_result_types::ScalarValueType::String,
                    nullable: true,
                },
            )
            .unwrap();
            let semantic = match slot {
                Some(slot) => semantic.bind_native_slots(&[slot]).unwrap(),
                None => semantic,
            };
            let mut input = fixture.single(0);
            input.scalar_schema = Some(semantic);
            let encoded = caller_encode(
                Some(&input),
                &[0],
                values,
                scalar_limits,
                &mut |_| Ok(()),
                &c,
            )
            .unwrap();
            assert_eq!(
                encoded
                    .0
                    .as_ref()
                    .unwrap()
                    .scalar_schema
                    .as_ref()
                    .unwrap()
                    .source_slot,
                slot
            );
            let decoded =
                caller_decode(encoded.0.as_ref(), read, scalar_limits, &mut |_| Ok(()), &c)
                    .unwrap();
            assert_eq!(decoded.0, Some(input));
        }
    });
}

#[test]
fn caller_result_overlapping_source_floors_accept_exact_union_and_reject_missing_backing() {
    let fixture = Fixture::new();
    let c = Control::default();
    fixture.with_tokens(&c, |values, read| {
        for (width, long_name) in [(1, false), (1024, false), (1, true)] {
            let mut input = fixture.single(0);
            input.output.columns = vec![p::ValueId::new(0); width].into_boxed_slice();
            input.fields = (0..width)
                .map(|index| p::ResultField {
                    domain: p::ResultValueDomain::Plain,
                    name: if long_name {
                        "x".repeat(VALUE_SOURCE + 64).into()
                    } else {
                        format!("v{index}").into()
                    },
                    alias: Some("result_alias".into()),
                    value: p::ValueId::new(0),
                    ty: fixture.roots[0].1.clone(),
                })
                .collect::<Vec<_>>()
                .into_boxed_slice();
            let ids = vec![0; width];
            let source_names: usize = input
                .fields
                .iter()
                .map(|field| field.name.len() + field.alias.as_ref().map_or(0, |v| v.len()))
                .sum();
            // Independent actual ResultPort loan geometry. The value namespace's
            // original whole-source invoice already includes these same loans.
            let result_floor = std::mem::size_of::<p::ResultPort>()
                + Layout::array::<p::ValueId>(width).unwrap().size()
                + Layout::array::<p::ResultField>(width).unwrap().size()
                + Layout::array::<u32>(ids.len()).unwrap().size()
                + source_names;
            let namespace_floor = values.retained_floor_header().unwrap();
            let source = namespace_floor.max(result_floor);
            let encode_at = |source| {
                let mut work = CompileCheckpoints::try_new(&c, CompilePhase::Encode)?;
                let mut parent = |_: &NodeProjectionFacts| Ok(());
                let result = prepare_result_encode_in(
                    Some(&input),
                    &ids,
                    values,
                    source,
                    limits(),
                    &mut parent,
                    &mut work,
                )
                .and_then(|prepared| prepared.emit_in(&mut parent, &mut work));
                finish(work, result)
            };
            c.arm(None);
            let encoded = encode_at(source).unwrap().0.unwrap();
            assert_eq!(encoded.fields.len(), width);
            for incomplete in [namespace_floor - 1, result_floor - 1] {
                c.arm(None);
                assert!(matches!(encode_at(incomplete), Err(Error::InvalidShape(_))));
            }
            let output = encoded.output.as_ref().unwrap();
            let result_floor = std::mem::size_of::<wire::ResultPort>()
                + Layout::array::<u32>(output.value_ids.capacity())
                    .unwrap()
                    .size()
                + Layout::array::<wire::ResultField>(encoded.fields.capacity())
                    .unwrap()
                    .size()
                + encoded
                    .fields
                    .iter()
                    .map(|field| {
                        field.name.capacity() + field.alias.as_ref().map_or(0, String::capacity)
                    })
                    .sum::<usize>();
            let namespace_floor = read.retained_floor_header().unwrap();
            let source = namespace_floor.max(result_floor);
            let decode_at = |source| {
                let mut work = CompileCheckpoints::try_new(&c, CompilePhase::Decode)?;
                let mut parent = |_: &NodeProjectionFacts| Ok(());
                let result = prepare_result_decode_in(
                    Some(&encoded),
                    read,
                    source,
                    limits(),
                    &mut parent,
                    &mut work,
                )
                .and_then(|prepared| prepared.emit_in(&mut parent, &mut work));
                finish(work, result)
            };
            c.arm(None);
            assert_eq!(decode_at(source).unwrap().0, Some(input.clone()));
            for incomplete in [namespace_floor - 1, result_floor - 1] {
                c.arm(None);
                assert!(matches!(decode_at(incomplete), Err(Error::InvalidShape(_))));
            }
        }
    });
}

#[test]
fn caller_result_shared_source_preserves_original_parent_refusal_without_footer() {
    let fixture = Fixture::new();
    let c = Control::default();
    fixture.with_tokens(&c, |values, read| {
        let input = fixture.single(0);
        let encoded = encode(Some(&input), &[0], values, SOURCE, limits(), &c)
            .unwrap()
            .0
            .unwrap();
        for cause in CAUSES {
            for decode in [false, true] {
                c.arm(None);
                let phase = if decode {
                    CompilePhase::Decode
                } else {
                    CompilePhase::Encode
                };
                let mut work = CompileCheckpoints::try_new(&c, phase).unwrap();
                let mut origin_trace = None;
                let mut calls = 0;
                let mut parent = |_: &NodeProjectionFacts| {
                    calls += 1;
                    origin_trace = Some(c.trace());
                    Err(cause.clone())
                };
                let result = if decode {
                    prepare_result_decode_in(
                        Some(&encoded),
                        read,
                        SOURCE,
                        limits(),
                        &mut parent,
                        &mut work,
                    )
                    .map(|_| ())
                } else {
                    prepare_result_encode_in(
                        Some(&input),
                        &[0],
                        values,
                        SOURCE,
                        limits(),
                        &mut parent,
                        &mut work,
                    )
                    .map(|_| ())
                };
                let result = finish(work, result);
                assert!(matches!(result, Err(Error::Control(actual)) if actual == cause));
                assert_eq!(calls, 1);
                assert_eq!(Some(c.trace()), origin_trace);
            }
        }
    });
}
