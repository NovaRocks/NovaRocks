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

//! Resource admission of raw package fields and call requests before Prost decoding.

use novarocks_plan_codec::physical_package_v2::{PackageWireError, prepare_package_wire_in};
use novarocks_plan_codec::resource_preflight_v2::{
    DecodeProjectionLimits, DecodeResourceProjection, DecodeResourceUsage,
    FragmentDecodeResourceModel, ResourceCursorStatus, ResourceModelError,
    testkit::{
        CallerControl, caller_model, causes, length_delimited as ld, limits,
        project_with_snapshots, varint, wide,
    },
};
use novarocks_proto::physical_package_v2 as wire;
use novarocks_proto::resource_layout::GeneratedResourceLayout;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
};
use prost::Message;
use prost::encoding::{WireType, encode_key, encode_varint};
use std::mem::{align_of, size_of};
use std::sync::Mutex;

const _: () = assert!(novarocks_proto::resource_layout::RESOURCE_LAYOUT_REVISION == 1);
const _: () = assert!(std::mem::size_of::<prost::encoding::DecodeContext>() != 0);

#[derive(Default)]
struct Control {
    events: Mutex<Vec<(CompilePhase, u32)>>,
    fail: Option<(CompilePhase, usize, CompileControlError)>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(units <= 256);
        let mut events = self.events.lock().unwrap();
        let ordinal = events.iter().filter(|(seen, _)| *seen == phase).count();
        events.push((phase, units));
        match self.fail.clone() {
            Some((target, at, error)) if target == phase && at == ordinal => Err(error),
            _ => Ok(()),
        }
    }
}

#[test]
fn library_profile_is_the_actual_locked_workspace_decoder_and_container_version() {
    let lock = include_str!("../../../../../Cargo.lock");
    let block = |name: &str| {
        lock.split("[[package]]")
            .find(|part| {
                part.lines()
                    .any(|line| line == format!("name = \"{name}\""))
            })
            .unwrap()
    };
    let models = block("novarocks-proto");
    assert!(models.contains("\"prost 0.13.5\""));
    assert!(block("bytes").contains("version = \"1.11.1\""));
}

#[test]
fn every_caller_envelope_is_independent_and_refuses_before_dto_allocation() {
    let model = FragmentDecodeResourceModel::try_new(&Control::default()).unwrap();
    let raw = wide();
    let baseline = model
        .preflight(&raw, limits(), &Control::default())
        .unwrap()
        .usage;
    let variants = [
        DecodeProjectionLimits {
            max_input_bytes: raw.len() - 1,
            ..limits()
        },
        DecodeProjectionLimits {
            max_requested_heap_bytes: baseline.cumulative_requested_heap_bytes_upper - 1,
            ..limits()
        },
        DecodeProjectionLimits {
            max_message_occurrences: baseline.message_occurrences - 1,
            ..limits()
        },
        DecodeProjectionLimits {
            max_field_occurrences: baseline.field_occurrences - 1,
            ..limits()
        },
        DecodeProjectionLimits {
            max_copied_bytes: baseline.copied_bytes_upper - 1,
            ..limits()
        },
        DecodeProjectionLimits {
            max_initialization_bytes: baseline.initialization_bytes_upper - 1,
            ..limits()
        },
        DecodeProjectionLimits {
            max_wire_depth: 0,
            ..limits()
        },
    ];
    for envelope in variants {
        assert!(matches!(
            model.preflight(&raw, envelope, &Control::default()),
            Err(ResourceModelError::Limit(_))
        ));
    }
    assert!(matches!(
        model.preflight(
            &raw,
            DecodeProjectionLimits {
                max_wire_depth: 101,
                ..limits()
            },
            &Control::default()
        ),
        Err(ResourceModelError::Schema(_))
    ));
    // plan_version is one opaque bytes scalar, independently of its byte count.
    let bytes = ld(1, b"0123456789abcdef");
    assert!(matches!(
        model.preflight(
            &bytes,
            DecodeProjectionLimits {
                max_scalar_elements: 0,
                ..limits()
            },
            &Control::default()
        ),
        Err(ResourceModelError::Limit(_))
    ));
}

#[test]
fn unknown_group_internal_keys_are_observed_and_counted_against_the_same_envelope() {
    let model = FragmentDecodeResourceModel::try_new(&Control::default()).unwrap();
    let mut raw = Vec::new();
    encode_key(100, WireType::StartGroup, &mut raw);
    for _ in 0..320 {
        encode_key(101, WireType::Varint, &mut raw);
        encode_varint(0, &mut raw);
    }
    encode_key(100, WireType::EndGroup, &mut raw);
    let result = model
        .preflight(&raw, limits(), &Control::default())
        .unwrap();
    assert_eq!(result.status, ResourceCursorStatus::Complete);
    assert_eq!(result.usage.field_occurrences, 322);
    assert_eq!(result.usage.message_occurrences, 1);
    assert!(matches!(
        model.preflight(
            &raw,
            DecodeProjectionLimits {
                max_field_occurrences: 321,
                ..limits()
            },
            &Control::default()
        ),
        Err(ResourceModelError::Limit(_))
    ));
}

#[test]
fn malformed_prefix_preserves_completed_resource_charges_and_ordinary_error_tail() {
    let model = FragmentDecodeResourceModel::try_new(&Control::default()).unwrap();
    let mut raw = wide();
    // A second types message declares bytes that are not available.
    raw.extend([0x22, 0xff, 0x7f]);
    let control = Control::default();
    let result = model.preflight(&raw, limits(), &control).unwrap();
    assert_eq!(result.status, ResourceCursorStatus::MalformedPrefix);
    assert!(result.usage.message_occurrences >= 322);
    assert!(result.usage.field_occurrences >= 321);
    let trace = control.events.into_inner().unwrap();
    assert!(trace.iter().any(|(_, units)| *units == 256));
    for error in causes() {
        let stop = Control {
            fail: Some((CompilePhase::Decode, trace.len() - 1, error.clone())),
            ..Control::default()
        };
        assert!(
            matches!(model.preflight(&raw,limits(),&stop),Err(ResourceModelError::Control(actual)) if actual==error)
        );
    }
}

#[test]
fn original_control_refuses_model_and_raw_scan_entry_quantum_tail_before_publication() {
    let baseline = Control::default();
    let model = FragmentDecodeResourceModel::try_new(&baseline).unwrap();
    let build_trace = baseline.events.into_inner().unwrap();
    let raw = wide();
    let baseline = Control::default();
    model.preflight(&raw, limits(), &baseline).unwrap();
    let decode_trace = baseline.events.into_inner().unwrap();
    for trace in [&build_trace, &decode_trace] {
        assert_eq!(trace[0].1, 0);
        assert!(trace.iter().any(|(_, units)| *units == 256));
        assert!(trace.iter().any(|(_, units)| *units > 0 && *units < 256));
    }
    for error in causes() {
        for at in 0..build_trace.len() {
            let stop = Control {
                fail: Some((CompilePhase::Validate, at, error.clone())),
                ..Control::default()
            };
            assert!(
                matches!(FragmentDecodeResourceModel::try_new(&stop),Err(ResourceModelError::Control(actual)) if actual==error)
            );
        }
        for at in 0..decode_trace.len() {
            let stop = Control {
                fail: Some((CompilePhase::Decode, at, error.clone())),
                ..Control::default()
            };
            assert!(
                matches!(model.preflight(&raw,limits(),&stop),Err(ResourceModelError::Control(actual)) if actual==error)
            );
        }
    }
}

#[test]
fn byte_replacements_charge_each_occurrence_and_error_work_independently() {
    let model = FragmentDecodeResourceModel::try_new(&Control::default()).unwrap();
    let mut raw = ld(1, b"x");
    raw.extend(ld(1, b"123456789"));
    let proof = model
        .preflight(&raw, limits(), &Control::default())
        .unwrap();
    // Each wire occurrence contributes both the temporary and destination.
    assert_eq!(
        proof.usage.cumulative_requested_heap_bytes_upper,
        proof.usage.error_requested_heap_bytes_upper + 2 * (1 + 9)
    );
    assert_eq!(
        proof.usage.copied_bytes_upper,
        proof.usage.error_requested_heap_bytes_upper + 3 * (1 + 9)
    );
    let limits = DecodeProjectionLimits {
        max_copied_bytes: proof.usage.copied_bytes_upper - 1,
        ..limits()
    };
    assert!(matches!(
        model.preflight(&raw, limits, &Control::default()),
        Err(ResourceModelError::Limit(_))
    ));
}

#[derive(Default)]
struct RequestControl {
    events: Mutex<Vec<(CompilePhase, u32)>>,
    failure: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for RequestControl {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::Decode);
        assert!(units <= 256);
        let mut events = self.events.lock().unwrap();
        let ordinal = events.len();
        events.push((phase, units));
        match self.failure.clone() {
            Some((at, cause)) if at == ordinal => Err(cause),
            _ => Ok(()),
        }
    }
}
struct ModelControl;
impl PureCompileControl for ModelControl {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::Validate);
        assert!(units <= 256);
        Ok(())
    }
}
fn model() -> FragmentDecodeResourceModel {
    FragmentDecodeResourceModel::try_new(&ModelControl).unwrap()
}

fn request() -> wire::UnitCallRequest {
    wire::UnitCallRequest {
        json_path: None,
        definition_id: Some(0),
        arguments: vec![
            wire::OriginalFunctionArgument {
                kind: Some(wire::original_function_argument::Kind::Value(
                    wire::OriginalValueArgument {
                        value_type_id: Some(0),
                        constant: None,
                    },
                )),
            },
            wire::OriginalFunctionArgument {
                kind: Some(wire::original_function_argument::Kind::Value(
                    wire::OriginalValueArgument {
                        value_type_id: Some(u32::MAX),
                        constant: Some(wire::ConstantReference {
                            pool_id: Some(0),
                            row_ordinal: 7,
                        }),
                    },
                )),
            },
            wire::OriginalFunctionArgument {
                kind: Some(wire::original_function_argument::Kind::Lambda(
                    wire::LambdaArgumentType {
                        parameter_value_type_ids: vec![0, u32::MAX, 7],
                        result_value_type_id: Some(0),
                    },
                )),
            },
        ],
        logical_argument_count: Some(2),
        expected_result_value_type_id: Some(u32::MAX),
    }
}
// Resource-only syntax fixture, not a semantically published unit. The real
// unit author checks definitions, requests and claims after carrier admission.
fn package(entries: Vec<wire::UnitCallRequest>) -> wire::FragmentPackage {
    wire::FragmentPackage {
        fragment: Some(wire::Fragment {
            nodes: vec![wire::PhysicalNode {
                expressions: Some(wire::ExpressionUnit {
                    requests: entries,
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        }),
        ..Default::default()
    }
}
fn decoded_requests(package: &wire::FragmentPackage) -> &Vec<wire::UnitCallRequest> {
    &package.fragment.as_ref().unwrap().nodes[0]
        .expressions
        .as_ref()
        .unwrap()
        .requests
}
fn wrap_request(raw_request: &[u8]) -> Vec<u8> {
    // Independent wire geometry: Package.fragment / Fragment.nodes /
    // PhysicalNode.expressions / ExpressionUnit.requests. No descriptor walk.
    ld(3, &ld(5, &ld(30, &ld(6, raw_request))))
}
fn size<T: GeneratedResourceLayout>() -> usize {
    assert_eq!(T::RESOURCE_LAYOUT.size, size_of::<T>());
    assert_eq!(T::RESOURCE_LAYOUT.alignment, align_of::<T>());
    size_of::<T>()
}
fn assert_prefixes(
    model: &FragmentDecodeResourceModel,
    raw: &[u8],
    envelope: DecodeProjectionLimits,
    trace: &[(CompilePhase, u32)],
    positions: &[usize],
) {
    for &at in positions {
        for cause in causes() {
            let control = RequestControl {
                failure: Some((at, cause.clone())),
                ..Default::default()
            };
            assert_eq!(
                model.preflight(raw, envelope, &control),
                Err(ResourceModelError::Control(cause))
            );
            assert_eq!(*control.events.lock().unwrap(), trace[..=at]);
        }
    }
}

#[test]
fn request_payload_presence_and_order_have_independent_wire_counts_and_storage_floor() {
    let original = request();
    let raw = package(vec![original.clone()]).encode_to_vec();
    assert_eq!(raw, wrap_request(&original.encode_to_vec()));
    let projection = model()
        .preflight(&raw, limits(), &RequestControl::default())
        .unwrap();
    assert_eq!(projection.status, ResourceCursorStatus::Complete);
    // Hand count: four outer messages, then one unit request, three argument
    // wrappers, two Value payloads, one reference and one Lambda.
    assert_eq!(projection.usage.message_occurrences, 12);
    assert_eq!(projection.usage.field_occurrences, 20);
    assert_eq!(projection.usage.scalar_elements, 11);
    let message_initialization_floor = size::<wire::FragmentPackage>()
        + size::<wire::Fragment>()
        + size::<wire::PhysicalNode>()
        + size::<wire::ExpressionUnit>()
        + size::<wire::UnitCallRequest>()
        + 3 * size::<wire::OriginalFunctionArgument>()
        + 2 * size::<wire::OriginalValueArgument>()
        + size::<wire::ConstantReference>()
        + size::<wire::LambdaArgumentType>();
    assert!(projection.usage.initialization_bytes_upper >= message_initialization_floor);

    let decoded = wire::FragmentPackage::decode(raw.as_slice()).unwrap();
    let entries = decoded_requests(&decoded);
    assert_eq!(entries, &vec![original]);
    let actual = &entries[0];
    let Some(wire::original_function_argument::Kind::Lambda(lambda)) =
        actual.arguments[2].kind.as_ref()
    else {
        panic!("ordered Lambda was lost");
    };
    assert_eq!(lambda.parameter_value_type_ids, [0, u32::MAX, 7]);
    assert_eq!(lambda.result_value_type_id, Some(0));
    let occupied_records = entries.len() * size_of::<wire::UnitCallRequest>()
        + decoded.fragment.as_ref().unwrap().nodes.len() * size_of::<wire::PhysicalNode>()
        + actual.arguments.len() * size_of::<wire::OriginalFunctionArgument>()
        + lambda.parameter_value_type_ids.len() * size_of::<u32>();
    assert!(occupied_records > 0);
    assert!(
        projection.usage.cumulative_requested_heap_bytes_upper
            >= projection.usage.error_requested_heap_bytes_upper + occupied_records
    );
}

#[test]
fn relation_request_carrier_keeps_the_real_site_and_original_argument_payload() {
    use novarocks_proto::physical_semantics_v2 as semantics;
    let scalar = request();
    let relation = wire::OriginalCallRequest {
        definition: Some(wire::CallRequestDefinition {
            kind: Some(wire::call_request_definition::Kind::Relational(
                semantics::CallSite {
                    kind: Some(semantics::call_site::Kind::Window(
                        semantics::NodeCallSite {
                            node_id: Some(0),
                            call: u32::MAX,
                        },
                    )),
                },
            )),
        }),
        arguments: scalar.arguments,
        logical_argument_count: scalar.logical_argument_count,
        expected_result_value_type_id: scalar.expected_result_value_type_id,
    };
    let package = wire::FragmentPackage {
        fragment: Some(wire::Fragment {
            call_requests: Some(wire::FragmentCallRequests {
                entries: vec![relation.clone()],
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    let raw = package.encode_to_vec();
    assert_eq!(raw, ld(3, &ld(9, &ld(1, &relation.encode_to_vec()))));
    let projection = model()
        .preflight(&raw, limits(), &RequestControl::default())
        .unwrap();
    assert_eq!(projection.status, ResourceCursorStatus::Complete);
    let decoded = wire::FragmentPackage::decode(raw.as_slice()).unwrap();
    assert_eq!(
        decoded
            .fragment
            .as_ref()
            .unwrap()
            .call_requests
            .as_ref()
            .unwrap()
            .entries,
        vec![relation]
    );
    let relation_floor = size::<wire::OriginalCallRequest>()
        + size::<wire::CallRequestDefinition>()
        + size::<semantics::CallSite>()
        + size::<semantics::NodeCallSite>();
    assert!(projection.usage.initialization_bytes_upper >= relation_floor);
}

#[test]
fn request_each_receiving_limit_accepts_exact_boundary_and_refuses_one_under() {
    let model = model();
    let raw = package(vec![request()]).encode_to_vec();
    let usage = model
        .preflight(&raw, limits(), &RequestControl::default())
        .unwrap()
        .usage;
    // Seven descents reach the Value's ConstantReference.
    let exact = DecodeProjectionLimits {
        max_input_bytes: raw.len(),
        max_requested_heap_bytes: usage.cumulative_requested_heap_bytes_upper,
        max_message_occurrences: 12,
        max_scalar_elements: 11,
        max_field_occurrences: 20,
        max_copied_bytes: usage.copied_bytes_upper,
        max_initialization_bytes: usage.initialization_bytes_upper,
        max_wire_depth: 7,
    };
    assert_eq!(
        model
            .preflight(&raw, exact, &RequestControl::default())
            .unwrap()
            .usage,
        usage
    );
    let under = [
        DecodeProjectionLimits {
            max_input_bytes: raw.len() - 1,
            ..exact
        },
        DecodeProjectionLimits {
            max_requested_heap_bytes: usage.cumulative_requested_heap_bytes_upper - 1,
            ..exact
        },
        DecodeProjectionLimits {
            max_message_occurrences: 11,
            ..exact
        },
        DecodeProjectionLimits {
            max_scalar_elements: 10,
            ..exact
        },
        DecodeProjectionLimits {
            max_field_occurrences: 19,
            ..exact
        },
        DecodeProjectionLimits {
            max_copied_bytes: usage.copied_bytes_upper - 1,
            ..exact
        },
        DecodeProjectionLimits {
            max_initialization_bytes: usage.initialization_bytes_upper - 1,
            ..exact
        },
        DecodeProjectionLimits {
            max_wire_depth: 6,
            ..exact
        },
    ];
    for envelope in under {
        assert!(matches!(
            model.preflight(&raw, envelope, &RequestControl::default()),
            Err(ResourceModelError::Limit(_))
        ));
    }
}

#[test]
fn request_unknown_fields_and_malformed_argument_keep_the_accounted_prefix() {
    let model = model();
    let original = request();
    let raw = wrap_request(&original.encode_to_vec());
    let baseline = model
        .preflight(&raw, limits(), &RequestControl::default())
        .unwrap()
        .usage;
    let mut unknown_request = original.encode_to_vec();
    unknown_request.extend(ld(100, &[0xff; 513]));
    let unknown = wrap_request(&unknown_request);
    let projection = model
        .preflight(&unknown, limits(), &RequestControl::default())
        .unwrap();
    assert_eq!(projection.status, ResourceCursorStatus::Complete);
    assert_eq!(projection.usage.field_occurrences, 21);
    assert_eq!(projection.usage.message_occurrences, 12);
    assert_eq!(projection.usage.scalar_elements, 11);
    assert_eq!(
        projection.usage.cumulative_requested_heap_bytes_upper,
        baseline.cumulative_requested_heap_bytes_upper
    );
    assert_eq!(
        wire::FragmentPackage::decode(unknown.as_slice()).unwrap(),
        package(vec![original.clone()])
    );
    assert!(matches!(
        model.preflight(
            &unknown,
            DecodeProjectionLimits {
                max_field_occurrences: 20,
                ..limits()
            },
            &RequestControl::default()
        ),
        Err(ResourceModelError::Limit(_))
    ));

    let mut malformed_request = original.encode_to_vec();
    // Known argument message construction is charged before its truncated
    // length varint fails. This is not acceptance of any request semantics.
    malformed_request.extend([0x12, 0x80]);
    let malformed = wrap_request(&malformed_request);
    let projection = model
        .preflight(&malformed, limits(), &RequestControl::default())
        .unwrap();
    assert_eq!(projection.status, ResourceCursorStatus::MalformedPrefix);
    assert_eq!(projection.usage.message_occurrences, 13);
    assert_eq!(projection.usage.field_occurrences, 21);
    assert_eq!(projection.usage.scalar_elements, 11);
    assert!(
        projection.usage.cumulative_requested_heap_bytes_upper
            > baseline.cumulative_requested_heap_bytes_upper
    );
    assert!(wire::FragmentPackage::decode(malformed.as_slice()).is_err());
}

#[test]
fn request_small_success_malformed_and_limit_keep_every_original_control_prefix() {
    let model = model();
    let mut malformed_request = request().encode_to_vec();
    malformed_request.extend([0x12, 0x80]);
    let inputs = [
        (package(vec![request()]).encode_to_vec(), limits(), false),
        (wrap_request(&malformed_request), limits(), false),
        (
            package(vec![request()]).encode_to_vec(),
            DecodeProjectionLimits {
                max_message_occurrences: 11,
                ..limits()
            },
            true,
        ),
    ];
    for (raw, envelope, is_limit) in inputs {
        let control = RequestControl::default();
        let result = model.preflight(&raw, envelope, &control);
        if is_limit {
            assert!(matches!(result, Err(ResourceModelError::Limit(_))));
        } else {
            assert!(result.is_ok());
        }
        let trace = control.events.into_inner().unwrap();
        assert_eq!(trace.first(), Some(&(CompilePhase::Decode, 0)));
        assert!(trace.len() >= 2);
        assert_prefixes(
            &model,
            &raw,
            envelope,
            &trace,
            &(0..trace.len()).collect::<Vec<_>>(),
        );
    }
}

#[test]
fn wide_request_wire_is_refused_before_prost_and_observes_real_decode_quanta() {
    let model = model();
    let raw = package(vec![request(); 320]).encode_to_vec();
    let control = RequestControl::default();
    let projection = model.preflight(&raw, limits(), &control).unwrap();
    assert_eq!(projection.status, ResourceCursorStatus::Complete);
    assert_eq!(projection.usage.message_occurrences, 4 + 8 * 320);
    assert_eq!(projection.usage.scalar_elements, 11 * 320);
    assert_eq!(projection.usage.field_occurrences, 3 + 17 * 320);
    // Independent entry-count floor, even before argument/Lambda backing.
    assert!(
        projection.usage.cumulative_requested_heap_bytes_upper
            >= 320 * size_of::<wire::UnitCallRequest>()
    );
    assert!(matches!(
        model.preflight(
            &raw,
            DecodeProjectionLimits {
                max_message_occurrences: 4 + 8 * 320 - 1,
                ..limits()
            },
            &RequestControl::default()
        ),
        Err(ResourceModelError::Limit(_))
    ));
    let trace = control.events.into_inner().unwrap();
    let quanta: Vec<_> = trace
        .iter()
        .enumerate()
        .filter_map(|(index, (_, units))| (*units == 256).then_some(index))
        .collect();
    assert!(quanta.len() > 2);
    let positions = [
        0,
        quanta[0],
        quanta[quanta.len() / 2],
        *quanta.last().unwrap(),
        trace.len() - 1,
    ];
    assert_prefixes(&model, &raw, limits(), &trace, &positions);
}

#[test]
fn json_path_payload_charges_generated_backing_and_large_text_before_decode() {
    use novarocks_proto::call_request as call;

    let mut original = request();
    let regex = "字".repeat(4_000);
    let path = call::JsonPathCall {
        mode: call::json_path_call::Mode::Strict as i32,
        inputs: vec![],
        nodes: vec![call::JsonPathNode {
            subtree_start: 0,
            kind: Some(call::json_path_node::Kind::LikeRegex(call::JsonPathRegex {
                value: Some(0),
                pattern: Some(regex.clone()),
                case_insensitive: true,
                ..Default::default()
            })),
        }],
        result_value_type_id: Some(0),
        policy: Some(call::json_path_call::Policy::Exists(call::JsonPathExists {
            on_error: call::json_path_exists::Behavior::Error as i32,
        })),
    };
    original.json_path = Some(Box::new(path));
    let raw = wrap_request(&original.encode_to_vec());
    let model = model();
    let projection = model
        .preflight(&raw, limits(), &RequestControl::default())
        .unwrap();
    assert_eq!(projection.status, ResourceCursorStatus::Complete);
    assert!(!projection.contains_retired_field);
    let usage = projection.usage;
    assert!(usage.copied_bytes_upper >= regex.len());
    let live_floor = size::<call::JsonPathCall>() + size::<call::JsonPathNode>() + regex.len();
    assert!(usage.cumulative_requested_heap_bytes_upper >= live_floor);

    let decoded = wire::FragmentPackage::decode(raw.as_slice()).unwrap();
    assert_eq!(&decoded_requests(&decoded)[0], &original);
    assert!(matches!(
        model.preflight(
            &raw,
            DecodeProjectionLimits {
                max_requested_heap_bytes: usage.cumulative_requested_heap_bytes_upper - 1,
                ..limits()
            },
            &RequestControl::default()
        ),
        Err(ResourceModelError::Limit(_))
    ));
}

#[test]
fn json_path_payload_at_relational_request_tag_is_refused_as_reserved() {
    // Fragment.call_requests.entries carries OriginalCallRequest. Tag six
    // belongs only to the separate UnitCallRequest message.
    let raw = ld(3, &ld(9, &ld(1, &ld(6, &[]))));
    let model = model();
    let control = RequestControl::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
    let token =
        prepare_package_wire_in(&raw, &model, limits(), &mut |_| Ok(()), &mut work).unwrap();
    assert!(matches!(
        token.materialize_in(&mut |_| Ok(()), &mut work),
        Err(PackageWireError::InvalidSource(
            "package contains a retired wire field"
        )),
    ));
    work.finish().unwrap();
}

#[test]
fn json_path_box_is_charged_before_an_invalid_optional_message_wire_type() {
    use novarocks_proto::call_request::JsonPathCall;
    let model = model();
    let mut unit = request().encode_to_vec();
    let base = model
        .preflight(&wrap_request(&unit), limits(), &RequestControl::default())
        .unwrap()
        .usage;
    encode_key(6, WireType::Varint, &mut unit);
    encode_varint(0, &mut unit);
    let bytes = wrap_request(&unit);
    let malformed = model
        .preflight(&bytes, limits(), &RequestControl::default())
        .unwrap();
    assert_eq!(malformed.status, ResourceCursorStatus::MalformedPrefix);
    assert_eq!(
        malformed.usage.cumulative_requested_heap_bytes_upper,
        base.cumulative_requested_heap_bytes_upper + size::<JsonPathCall>(),
    );
    assert!(wire::FragmentPackage::decode(bytes.as_slice()).is_err());
}

fn project(
    model: &FragmentDecodeResourceModel,
    raw: &[u8],
    limits: DecodeProjectionLimits,
    control: &CallerControl,
    snapshots: &mut Vec<DecodeResourceUsage>,
) -> Result<DecodeResourceProjection, ResourceModelError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Decode)?;
    let projection = project_with_snapshots(model, raw, limits, snapshots, &mut work)?;
    work.finish()?;
    Ok(projection)
}

#[test]
fn caller_projection_preserves_original_raw_occurrences_and_plain_trace() {
    let model = caller_model();
    // Fragment.id deliberately keeps a lawful noncanonical representation.
    let noncanonical = ld(3, &[0x08, 0x81, 0x00]);
    let mut duplicate = ld(1, b"a");
    duplicate.extend(ld(1, b"bc"));
    let mut unknown_group = Vec::new();
    encode_key(9900, WireType::StartGroup, &mut unknown_group);
    unknown_group.extend(varint(9901, u64::MAX));
    encode_key(9900, WireType::EndGroup, &mut unknown_group);
    let malformed = [0x0a, 0x04, 1];
    for raw in [
        &[][..],
        &noncanonical,
        &duplicate,
        &unknown_group,
        &malformed,
    ] {
        let plain = CallerControl::default();
        let caller = CallerControl::default();
        let original = model.preflight(raw, limits(), &plain).unwrap();
        let mut snapshots = Vec::new();
        let projected = project(&model, raw, limits(), &caller, &mut snapshots).unwrap();
        assert_eq!(projected, original);
        assert_eq!(caller.trace(), plain.trace());
        assert!(snapshots.iter().all(|f| f.input_bytes == raw.len()));
        assert_eq!(
            projected.usage.root_inline_bytes,
            size_of::<novarocks_proto::physical_package_v2::FragmentPackage>()
        );
    }
}

#[test]
fn original_bytes_request_and_copy_geometry_have_independent_delta_oracle() {
    let model = caller_model();
    let empty = project(
        &model,
        &[],
        limits(),
        &CallerControl::default(),
        &mut Vec::new(),
    )
    .unwrap()
    .usage;
    let raw = ld(1, &[7; 16]);
    let bytes = project(
        &model,
        &raw,
        limits(),
        &CallerControl::default(),
        &mut Vec::new(),
    )
    .unwrap()
    .usage;
    // The borrowed-slice merge copies the payload twice.
    assert_eq!(
        bytes.cumulative_requested_heap_bytes_upper - empty.cumulative_requested_heap_bytes_upper,
        2 * 16
    );
    assert_eq!(bytes.copied_bytes_upper - empty.copied_bytes_upper, 3 * 16);
    assert_eq!(
        bytes.initialization_bytes_upper - empty.initialization_bytes_upper,
        size_of::<novarocks_proto::physical_package_v2::FragmentPackage>() + size_of::<Vec<u8>>()
    );
    assert_eq!(bytes.scalar_elements, 1);
    assert_eq!(bytes.message_occurrences, 1);
    assert_eq!(bytes.field_occurrences, 1);
    assert_eq!(
        bytes.error_requested_heap_bytes_upper,
        empty.error_requested_heap_bytes_upper
    );
}

#[test]
fn captured_unknown_group_depth_is_numeric_before_parent_snapshot_and_progress() {
    let model = caller_model();
    let mut raw = Vec::new();
    encode_key(9900, WireType::StartGroup, &mut raw);
    encode_key(9900, WireType::EndGroup, &mut raw);
    let bound = DecodeProjectionLimits {
        max_wire_depth: 0,
        ..limits()
    };
    for cause in causes() {
        let control = CallerControl::default();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
        let mut observed = Vec::new();
        assert_eq!(
            model.preflight_in(
                &raw,
                bound,
                &mut |facts| {
                    observed.push(*facts);
                    if facts.field_occurrences > 0 {
                        Err(cause.clone())
                    } else {
                        Ok(())
                    }
                },
                &mut work
            ),
            Err(ResourceModelError::Control(
                CompileControlError::ResourceExhausted
            ))
        );
        assert_eq!(observed.len(), 1);
        assert_eq!(control.trace(), vec![(CompilePhase::Decode, 0)]);
    }
}

#[test]
fn captured_enclosing_initialization_admits_before_real_length_progress_at_256() {
    let model = caller_model();
    let mut raw = Vec::new();
    // Real unknown varints249 + empty Fragment message4 + payload loop/key2
    // leave pending255 at the actual captured enclosing-init snapshot.
    for _ in 0..83 {
        raw.extend(varint(9900, 1));
    }
    raw.extend(ld(3, &[]));
    raw.extend(ld(1, &[3; 16]));
    let baseline = CallerControl::default();
    let mut work = CompileCheckpoints::try_new(&baseline, CompilePhase::Decode).unwrap();
    let mut enclosing = None;
    let result = model.preflight_in(
        &raw,
        limits(),
        &mut |facts| {
            if facts.field_occurrences == 85 && facts.scalar_elements == 0 {
                assert_eq!(baseline.trace(), vec![(CompilePhase::Decode, 0)]);
                enclosing = Some(*facts);
            }
            Ok(())
        },
        &mut work,
    );
    let projected = result.unwrap();
    work.finish().unwrap();
    let enclosing = enclosing.expect("real enclosing initializer before length read");
    assert_eq!(enclosing.message_occurrences, 2);
    assert!(enclosing.initialization_bytes_upper < projected.usage.initialization_bytes_upper);
    assert_eq!(baseline.trace()[1], (CompilePhase::Decode, 256));
    let maximum = enclosing.initialization_bytes_upper - 1;
    for cause in causes() {
        let control = CallerControl::refusing(1, cause);
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
        let mut last = DecodeResourceUsage::default();
        let result = model.preflight_in(
            &raw,
            limits(),
            &mut |facts| {
                last = *facts;
                if facts.initialization_bytes_upper > maximum {
                    Err(CompileControlError::ResourceExhausted)
                } else {
                    Ok(())
                }
            },
            &mut work,
        );
        assert_eq!(
            result,
            Err(ResourceModelError::Control(
                CompileControlError::ResourceExhausted
            ))
        );
        assert_eq!(last, enclosing);
        assert_eq!(control.trace(), vec![(CompilePhase::Decode, 0)]);
    }
}
