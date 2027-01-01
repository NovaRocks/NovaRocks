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

use novarocks_plan_codec::physical_package_v2::{PackageWireError, prepare_package_wire_in};
use novarocks_plan_codec::resource_preflight_v2::{
    DecodeResourceUsage, FragmentDecodeResourceModel, ResourceCursorStatus,
    testkit::{causes, length_delimited, limits},
};
use novarocks_proto::physical_package_v2 as wire;
use novarocks_scalar_types::CompilePhase;
use novarocks_scalar_types::{CompileCheckpoints, CompileControlError, PureCompileControl};
use prost::Message;
use prost::encoding::{WireType, encode_key, encode_varint};
use std::sync::Mutex;

#[derive(Default)]
struct Control {
    trace: Mutex<Vec<(CompilePhase, u32)>>,
    fail: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(units <= 256);
        let mut trace = self.trace.lock().unwrap();
        let ordinal = trace.len();
        trace.push((phase, units));
        if let Some((target, cause)) = self.fail.clone()
            && ordinal == target
        {
            return Err(cause);
        }
        Ok(())
    }
}
impl Control {
    fn trace(&self) -> Vec<(CompilePhase, u32)> {
        self.trace.lock().unwrap().clone()
    }
}
fn model() -> FragmentDecodeResourceModel {
    // Generated schema construction is a separate host owner, not part of the
    // Decode entry whose exact trace these tests inspect.
    FragmentDecodeResourceModel::try_new(&Control::default()).unwrap()
}
fn decode(
    raw: &[u8],
    model: &FragmentDecodeResourceModel,
    control: &Control,
    snapshots: &mut Vec<DecodeResourceUsage>,
) -> Result<wire::FragmentPackage, PackageWireError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Decode)?;
    let mut admit = |facts: &DecodeResourceUsage| {
        snapshots.push(*facts);
        Ok(())
    };
    let result = prepare_package_wire_in(raw, model, limits(), &mut admit, &mut work)
        .and_then(|prepared| prepared.materialize_in(&mut admit, &mut work));
    if matches!(&result, Err(PackageWireError::Control(_))) {
        return result;
    }
    work.finish()?;
    result
}

#[test]
fn generated_dto_presence_survives_byte_admission_without_semantic_publication() {
    let model = model();
    let source = wire::FragmentPackage {
        plan_version: vec![7; 16],
        fragment: Some(wire::Fragment {
            id: u32::MAX,
            root_node_id: Some(0),
            call_requests: Some(Default::default()),
            ..Default::default()
        }),
        types: Some(Default::default()),
        calls: Some(Default::default()),
        parameters: Some(Default::default()),
        cuts: Some(Default::default()),
        layouts: vec![wire::FrozenWriteLayoutRecipe {
            node_id: Some(0),
            connector_binding_id: Some(7),
            recipe_payload_id: Some(u32::MAX),
            input_field_tokens: [9_u8; 32].to_vec(),
        }],
        result: Some(Default::default()),
        ..Default::default()
    };
    let raw = source.encode_to_vec();
    let mut snapshots = Vec::new();
    let decoded = decode(&raw, &model, &Control::default(), &mut snapshots).unwrap();
    assert_eq!(decoded, source);
    assert_eq!(
        decoded,
        wire::FragmentPackage::decode(raw.as_slice()).unwrap()
    );
    assert!(snapshots.len() > 1);
    assert_eq!(snapshots.last(), snapshots.get(snapshots.len() - 2));
    assert!(snapshots.iter().all(|facts| facts.input_bytes == raw.len()));
    // An empty protobuf is a valid untrusted DTO, but cannot satisfy the
    // required semantic tables. No checked PhysicalPlan package is returned.
    let empty = decode(&[], &model, &Control::default(), &mut Vec::new()).unwrap();
    assert!(empty.fragment.is_none());
    assert!(empty.plan_version.is_empty());
    assert!(empty.calls.is_none());
}

#[test]
fn original_prost_unknown_groups_noncanonical_and_overwritten_fields_remain_authoritative() {
    let model = model();
    let mut raw = length_delimited(1, &[3; 16]);
    raw.extend(length_delimited(1, &[9; 16]));
    // Fragment.id encoded as a legal noncanonical varint.
    raw.extend(length_delimited(3, &[0x08, 0x82, 0x00]));
    encode_key(9900, WireType::StartGroup, &mut raw);
    encode_key(9901, WireType::Varint, &mut raw);
    encode_varint(u64::MAX, &mut raw);
    encode_key(9900, WireType::EndGroup, &mut raw);
    let mut snapshots = Vec::new();
    let actual = decode(&raw, &model, &Control::default(), &mut snapshots).unwrap();
    assert_eq!(
        actual,
        wire::FragmentPackage::decode(raw.as_slice()).unwrap()
    );
    assert_eq!(actual.plan_version, vec![9; 16]);
    assert_eq!(actual.fragment.unwrap().id, 2);
    let projection = model
        .preflight(&raw, limits(), &Control::default())
        .unwrap();
    assert_eq!(snapshots.last(), Some(&projection.usage));
    assert!(projection.usage.scalar_elements >= 3);
    assert!(projection.usage.copied_bytes_upper >= 2 * 3 * 16);
}

#[test]
fn malformed_prefix_uses_original_library_error_and_caller_ordinary_tail() {
    let model = model();
    let raw = [0x0a, 0x04, 1];
    let original = wire::FragmentPackage::decode(raw.as_slice()).unwrap_err();
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
    let prepared =
        prepare_package_wire_in(&raw, &model, limits(), &mut |_| Ok(()), &mut work).unwrap();
    assert_eq!(
        prepared.projection().status,
        ResourceCursorStatus::MalformedPrefix
    );
    let error = prepared
        .materialize_in(&mut |_| Ok(()), &mut work)
        .unwrap_err();
    let PackageWireError::Protobuf(error) = error else {
        panic!("malformed bytes must retain the original Prost error");
    };
    assert_eq!(error.to_string(), original.to_string());
    let before = control.trace();
    work.finish().unwrap();
    assert_eq!(control.trace().len(), before.len() + 1);
    assert_eq!(control.trace().last(), Some(&(CompilePhase::Decode, 0)));
}

#[test]
fn final_parent_refusal_precedes_progress_and_library_materialization() {
    let model = model();
    let raw = length_delimited(1, &[7; 16]);
    let baseline = Control::default();
    let mut baseline_work = CompileCheckpoints::try_new(&baseline, CompilePhase::Decode).unwrap();
    prepare_package_wire_in(&raw, &model, limits(), &mut |_| Ok(()), &mut baseline_work).unwrap();
    let before = baseline.trace();
    for late_cause in causes() {
        let control = Control {
            fail: Some((before.len(), late_cause)),
            ..Default::default()
        };
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
        let prepared =
            prepare_package_wire_in(&raw, &model, limits(), &mut |_| Ok(()), &mut work).unwrap();
        let expected = prepared.projection().usage;
        let mut calls = 0;
        let result = prepared.materialize_in(
            &mut |facts| {
                calls += 1;
                assert_eq!(*facts, expected);
                Err(CompileControlError::ResourceExhausted)
            },
            &mut work,
        );
        assert!(matches!(
            result,
            Err(PackageWireError::Control(
                CompileControlError::ResourceExhausted
            ))
        ));
        assert_eq!(calls, 1);
        assert_eq!(control.trace(), before);
    }
}

#[test]
fn prepared_bytes_cannot_be_materialized_under_another_actual_controller() {
    let model = model();
    let original = Control::default();
    let other = Control::default();
    let raw = length_delimited(1, &[1; 16]);
    let mut original_work = CompileCheckpoints::try_new(&original, CompilePhase::Decode).unwrap();
    let prepared =
        prepare_package_wire_in(&raw, &model, limits(), &mut |_| Ok(()), &mut original_work)
            .unwrap();
    let before = original.trace();
    let mut other_work = CompileCheckpoints::try_new(&other, CompilePhase::Decode).unwrap();
    let mut calls = 0;
    let result = prepared.materialize_in(
        &mut |_| {
            calls += 1;
            Ok(())
        },
        &mut other_work,
    );
    assert!(matches!(result, Err(PackageWireError::InvalidSource(_))));
    assert_eq!(calls, 0);
    assert_eq!(original.trace(), before);
    assert_eq!(other.trace(), vec![(CompilePhase::Decode, 0)]);
}

#[test]
fn every_actual_decode_callback_preserves_control_identity_without_late_footer() {
    let model = model();
    for raw in [length_delimited(1, &[6; 16]), vec![0x0a, 0x08, 1]] {
        let baseline = Control::default();
        let result = decode(&raw, &model, &baseline, &mut Vec::new());
        assert!(result.is_ok() || matches!(result, Err(PackageWireError::Protobuf(_))));
        let trace = baseline.trace();
        assert!(trace.len() >= 3);
        assert!(
            trace
                .iter()
                .all(|(phase, _)| *phase == CompilePhase::Decode)
        );
        for at in 0..trace.len() {
            for cause in causes() {
                let control = Control {
                    fail: Some((at, cause.clone())),
                    ..Default::default()
                };
                assert!(
                    matches!(decode(&raw, &model, &control, &mut Vec::new()), Err(PackageWireError::Control(actual)) if actual == cause)
                );
                assert_eq!(control.trace(), trace[..=at]);
            }
        }
    }
}

#[test]
fn production_wire_projection_counts_legal_occurrences_without_a_second_quota() {
    use novarocks_plan_codec::physical_package_v2::PackageDecodeLimits;
    use novarocks_plan_codec::resource_preflight_v2::{DecodeProjectionLimits, ResourceModelError};
    use novarocks_proto::physical_package_v2::FragmentPackage;

    // Lawful unknown varints fit the existing carrier. Their
    // number is accounted for, but is not a separate allocation quota.
    // Required package semantics remain the regular receiver's concern.
    const OCCURRENCES: usize = 1_000_001;
    let mut field = Vec::new();
    encode_key(100_000, WireType::Varint, &mut field);
    encode_varint(0, &mut field);
    let raw = field.repeat(OCCURRENCES);
    let model = FragmentDecodeResourceModel::try_new(&super::fixtures::Uninterrupted).unwrap();
    let limits = PackageDecodeLimits::FROZEN.wire;
    let projection = model
        .preflight(&raw, limits, &super::fixtures::Uninterrupted)
        .unwrap();
    assert_eq!(projection.status, ResourceCursorStatus::Complete);
    assert_eq!(projection.usage.field_occurrences, OCCURRENCES);
    assert_eq!(projection.usage.input_bytes, raw.len());
    FragmentPackage::decode(raw.as_slice()).expect("the pinned decoder accepts lawful fields");

    // Explicit caller policies are still enforced. Only the unexplained
    // production default quota was removed, not the caller's authority.
    assert!(matches!(
        model.preflight(
            &raw,
            DecodeProjectionLimits {
                max_field_occurrences: OCCURRENCES - 1,
                ..limits
            },
            &super::fixtures::Uninterrupted,
        ),
        Err(ResourceModelError::Limit(
            "protobuf field occurrences exceed caller limit"
        ))
    ));
}

#[test]
fn display_annotations_do_not_change_executable_package_bytes() {
    use novarocks_physical_plan::{
        AnnotationSubject, FragmentId, FragmentSink, PlanAnnotation, PlanBuilder,
        testkit::{
            constant_fixture::{ConstantFixture, publish_plan},
            plan::{literal_fragment, version},
        },
    };
    use novarocks_plan_codec::physical_package_v2::testkit::roundtrip::{encode, plan_packages};
    let id = FragmentId::new(1);
    let mut constants = ConstantFixture::new();
    let (fragment, value) = literal_fragment(id, FragmentSink::Noop, false, &mut constants);
    let bytes = |name: &str| {
        let mut builder = PlanBuilder::new(version());
        builder.add_fragment(fragment.clone()).unwrap();
        builder.add_annotation(PlanAnnotation {
            subject: AnnotationSubject::Value(id, value),
            key: "sql.display_name".into(),
            value: name.into(),
        });
        let plan = publish_plan(builder, &constants).unwrap();
        encode(&plan_packages(&plan)[&id]).unwrap()
    };
    assert_eq!(bytes("first"), bytes("other"));
}

#[test]
fn runtime_filter_package_roundtrips_numbered_endpoints_byte_identically() {
    use novarocks_physical_plan as p;
    use novarocks_physical_plan::RuntimeFilterBindingRole::{Consumer, Producer};
    use novarocks_physical_plan::testkit::package::frozen_key_scan;
    use novarocks_physical_plan::testkit::runtime_filter_binding::{
        BROADCAST_FILTER, BROADCAST_FRAGMENT, PARTITIONED_CONSUMER_FRAGMENT, PARTITIONED_FILTER,
        PARTITIONED_PRODUCER_FRAGMENT, numbered_plan, scan_node,
    };
    use novarocks_plan_codec::physical_package_v2::testkit::decode_limits;
    use novarocks_plan_codec::physical_package_v2::testkit::roundtrip::{
        Control, encode, model, mutated, reading_plan_packages, refused,
    };
    use novarocks_plan_codec::physical_package_v2::{
        PackageDecodeError, decode_fragment_package, encode_fragment_package,
    };

    let plan = numbered_plan();
    let numbered = p::runtime_filter_bindings(&plan).unwrap();
    assert_eq!(
        numbered
            .iter()
            .map(|binding| (
                binding.binding_id.get(),
                binding.fragment.get(),
                binding.role
            ))
            .collect::<Vec<_>>(),
        [
            (1, PARTITIONED_PRODUCER_FRAGMENT, Producer),
            (2, BROADCAST_FRAGMENT, Producer),
            (3, BROADCAST_FRAGMENT, Consumer(0)),
            (4, PARTITIONED_CONSUMER_FRAGMENT, Consumer(0)),
        ]
    );
    let reads = [
        (BROADCAST_FRAGMENT, BROADCAST_FILTER),
        (PARTITIONED_CONSUMER_FRAGMENT, PARTITIONED_FILTER),
    ]
    .into_iter()
    .map(|(fragment, filter)| {
        let fragment = &plan.fragments()[&p::FragmentId::new(fragment)];
        let scan = scan_node(fragment);
        let p::NodeKind::Scan { occurrence, .. } = &fragment.nodes()[&scan].kind else {
            unreachable!("the fixture names its scan")
        };
        let filters = [(p::RuntimeFilterId::new(filter), 0)];
        (*occurrence, frozen_key_scan(fragment, scan, &filters))
    })
    .collect();
    let packages = reading_plan_packages(&plan, &reads);
    assert_eq!(packages.len(), plan.fragments().len());
    for (id, package) in &packages {
        let slice = numbered
            .iter()
            .filter(|binding| binding.fragment == *id)
            .map(|b| b.binding_id)
            .collect::<Vec<_>>();
        assert_eq!(
            package
                .cuts()
                .runtime_filters
                .iter()
                .flat_map(|f| f
                    .producer
                    .iter()
                    .map(|p| p.binding_id)
                    .chain(f.consumers.iter().map(|c| c.binding_id)))
                .collect::<Vec<_>>(),
            slice,
            "{}",
            id.get()
        );
        let bytes = encode(package).unwrap_or_else(|e| panic!("{}: {e}", id.get()));
        let decoded =
            decode_fragment_package(&bytes, &model(), &decode_limits(), &Control::default())
                .unwrap_or_else(|e| panic!("{}: {e}", id.get()));
        assert_eq!(decoded.cuts(), package.cuts(), "{}", id.get());
        assert_eq!(encode(&decoded).unwrap(), bytes, "{}", id.get());
    }

    let package = &packages[&p::FragmentId::new(BROADCAST_FRAGMENT)];
    let dto = encode_fragment_package(package, &Control::default()).unwrap();
    let local = &dto.cuts.as_ref().unwrap().runtime_filters[0];
    assert_eq!(local.id, Some(BROADCAST_FILTER));
    assert_eq!(local.producer.as_ref().unwrap().binding_id, Some(2));
    assert_eq!(local.consumers[0].binding_id, Some(3));
    for id in [None, Some(0)] {
        for producer in [true, false] {
            let err = refused(&mutated(package, |d| {
                let filter = &mut d.cuts.as_mut().unwrap().runtime_filters[0];
                if producer {
                    filter.producer.as_mut().unwrap().binding_id = id;
                } else {
                    filter.consumers[0].binding_id = id;
                }
            }));
            assert!(matches!(err, PackageDecodeError::Node(_)), "{err}");
        }
    }
    // Bindings share one namespace across both producer and consumer sites.
    for case in 0..2 {
        let duplicate = refused(&mutated(package, |d| {
            let filter = &mut d.cuts.as_mut().unwrap().runtime_filters[0];
            match case {
                0 => filter.consumers.push(filter.consumers[0].clone()),
                _ => filter.consumers[0].binding_id = filter.producer.as_ref().unwrap().binding_id,
            }
        }));
        let PackageDecodeError::Package(p::FragmentPackageError::Structure(errors)) = duplicate
        else {
            panic!("a repeated binding must fail fragment validation: {duplicate:?}");
        };
        assert!(
            errors
                .errors()
                .iter()
                .any(|e| e.message() == "duplicate runtime filter endpoint binding id"),
            "{errors:?}"
        );
    }
    for case in 0..4 {
        let err = refused(&mutated(package, |d| {
            let filter = &mut d.cuts.as_mut().unwrap().runtime_filters[0];
            let endpoint = filter.consumers[0].endpoint.as_mut().unwrap();
            match case {
                0 => endpoint.node_id = Some(u32::MAX),
                1 => endpoint.value_ids[0] = u32::MAX,
                2 => endpoint.fragment_id = Some(u32::MAX),
                _ => {
                    filter.consumers[0].apply_point = filter.producer.as_ref().unwrap().apply_point
                }
            }
        }));
        assert!(
            matches!(
                err,
                PackageDecodeError::Package(p::FragmentPackageError::Structure(_))
            ),
            "{err}"
        );
    }
}
