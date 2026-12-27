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
use crate::physical_properties_v2::PhysicalPropertyProjectionLimits;
use novarocks_scalar_types::{CompilePhase, PureCompileControl, SemanticParameters};
use std::{collections::BTreeMap, sync::Mutex};
const SOURCE: usize = 1 << 20;
const CAUSES: [CompileControlError; 3] = [
    CompileControlError::Cancelled,
    CompileControlError::DeadlineExceeded,
    CompileControlError::ResourceExhausted,
];
#[derive(Default)]
struct Control {
    events: Mutex<Vec<(CompilePhase, u32)>>,
    stop: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(units <= 256);
        let mut events = self.events.lock().unwrap();
        let at = events.len();
        if let Some((stop, _)) = self.stop {
            assert!(at <= stop, "callback after refusal");
        }
        events.push((phase, units));
        match self.stop.clone() {
            Some((stop, cause)) if stop == at => Err(cause),
            _ => Ok(()),
        }
    }
}
impl Control {
    fn trace(&self) -> Vec<(CompilePhase, u32)> {
        self.events.lock().unwrap().clone()
    }
}
fn limits() -> PackageMetadataProjectionLimits {
    PackageMetadataProjectionLimits {
        max_input_nodes: 0,
        max_value_references: 0,
        max_list_items: 1024,
        max_allocation_requests: 8192,
        max_allocation_request_bytes: SOURCE,
        max_coexisting_source_and_request_bytes: 4 * SOURCE,
        max_work: 64 * SOURCE,
        properties: PhysicalPropertyProjectionLimits {
            max_value_references: 0,
            max_allocation_requests: 0,
            max_allocation_request_bytes: 0,
            max_coexisting_source_and_request_bytes: SOURCE,
            max_work: 1024,
        },
    }
}
fn admission() -> p::FragmentPackageAdmission {
    p::FragmentPackageAdmission {
        source_retained_bytes: SOURCE,
        property_projection_limits: p::PropertyProofProjectionLimits {
            max_request_bytes: SOURCE,
            max_coexisting_bytes: 4 * SOURCE,
            max_projection_work: 64 * SOURCE,
        },
    }
}
fn package() -> p::FragmentPackage {
    let control = Control::default();
    let node = p::NodeId::new(u32::MAX);
    let fragment = p::Fragment::try_from_structure_observed(
        p::FragmentStructureInput {
            summaries: Box::default(),
            stage_placement: novarocks_physical_plan::StagePlacementPolicy::Singleton,
            input_completion: novarocks_physical_plan::FragmentInputCompletion::MayShortCircuit,
            id: p::FragmentId::new(0),
            root: node,
            values: BTreeMap::new(),
            nodes: BTreeMap::from([(
                node,
                p::PhysicalNode {
                    expressions: None,
                    id: node,
                    inputs: Box::default(),
                    required_inputs: Box::default(),
                    output_properties: p::PhysicalProperties {
                        local: novarocks_physical_plan::LocalLayout::Unknown,
                        distribution: p::Distribution::Singleton,
                        row_multiplicity: p::RowMultiplicity::SingleCopy,
                        ordering: Box::default(),
                    },
                    output: p::OutputPort {
                        node,
                        columns: Box::default(),
                    },
                    kind: p::NodeKind::Values {
                        rows: Box::from([Box::default()]),
                    },
                },
            )]),
            sink: p::FragmentSink::Noop,
            dop_domain: p::PipelineDopDomain {
                min: 2,
                max: 8,
                requires_power_of_two: true,
            },
            runtime_filters: Box::default(),
        },
        &control,
    )
    .unwrap()
    .with_call_requests_observed(vec![], &control)
    .unwrap();
    p::FragmentPackage::try_new(
        p::FragmentPackageInput {
            constants: p::ConstantPools::empty(),
            version: p::PlanVersionId::try_new([19; 16]).unwrap(),
            fragment,
            cuts: p::FragmentCuts::default(),
            result: None,
            parameters: SemanticParameters::default(),
            scans: BTreeMap::new(),
            writes: BTreeMap::new(),
            layouts: Default::default(),
        },
        admission(),
        &control,
    )
    .unwrap()
}
fn raw() -> wire::FragmentPackage {
    wire::FragmentPackage {
        plan_version: vec![19; 16],
        ..Default::default()
    }
}
type Run<T> = (
    Result<(T, PackageMetadataProjectionFacts), Error>,
    Vec<(CompilePhase, u32)>,
);
fn decode(
    input: &wire::FragmentPackage,
    c: &Control,
    l: PackageMetadataProjectionLimits,
) -> Run<DecodedPackageMetadata> {
    let result = (|| {
        let mut work = CompileCheckpoints::try_new(c, CompilePhase::Decode)?;
        let result = decode_package_metadata_observed(input, SOURCE, l, &mut |_| Ok(()), &mut work);
        if matches!(&result, Err(Error::Control(_))) {
            return result;
        }
        work.finish()?;
        result
    })();
    (result, c.trace())
}
fn encode(
    input: &p::FragmentPackage,
    c: &Control,
    l: PackageMetadataProjectionLimits,
) -> Run<EncodedPackageMetadata> {
    let result = (|| {
        let mut work = CompileCheckpoints::try_new(c, CompilePhase::Encode)?;
        let result = encode_package_metadata_observed(input, SOURCE, l, &mut |_| Ok(()), &mut work);
        if matches!(&result, Err(Error::Control(_))) {
            return result;
        }
        work.finish()?;
        result
    })();
    (result, c.trace())
}

#[test]
fn metadata_round_trip_preserves_version_identity() {
    let source = package();
    let encoded = encode(&source, &Control::default(), limits()).0.unwrap().0;
    assert_eq!(encoded.plan_version, raw().plan_version);
    let decoded = decode(&raw(), &Control::default(), limits()).0.unwrap().0;
    assert_eq!(decoded.version, source.version());
}
#[test]
fn metadata_malformed_and_zero_version_retain_typed_errors() {
    let cases: [fn(&mut wire::FragmentPackage); 2] = [
        |v| v.plan_version.pop().map(drop).unwrap(),
        |v| v.plan_version = vec![0; 16],
    ];
    for (at, mutate) in cases.into_iter().enumerate() {
        let mut input = raw();
        mutate(&mut input);
        let error = decode(&input, &Control::default(), limits())
            .0
            .err()
            .unwrap();
        if at == 1 {
            assert!(matches!(
                error,
                Error::Identity(p::IdentityError::ZeroPlanVersion)
            ));
        } else {
            assert!(matches!(error, Error::InvalidShape(_)));
        }
    }
}

#[test]
fn metadata_hand_layout_inventory_and_each_nonzero_axis_have_exact_and_under_gates() {
    let source = package();
    let facts = encode(&source, &Control::default(), limits()).0.unwrap().1;
    assert_eq!(facts.allocation_requests_upper_bound, 1);
    assert_eq!(facts.allocation_request_bytes_upper_bound, 16);
    assert_eq!(
        facts.coexisting_source_and_request_bytes_upper_bound,
        SOURCE + 16
    );
    assert_eq!(facts.list_item_count, 0);
    let mut exact = limits();
    exact.max_list_items = 0;
    exact.max_allocation_requests = 1;
    exact.max_allocation_request_bytes = 16;
    exact.max_coexisting_source_and_request_bytes = SOURCE + 16;
    exact.max_work = facts.cumulative_work_upper_bound;
    assert!(encode(&source, &Control::default(), exact).0.is_ok());
    for axis in 0..4 {
        let mut under = exact;
        match axis {
            0 => under.max_allocation_requests -= 1,
            1 => under.max_allocation_request_bytes -= 1,
            2 => under.max_coexisting_source_and_request_bytes -= 1,
            _ => under.max_work -= 1,
        };
        assert!(matches!(
            encode(&source, &Control::default(), under).0,
            Err(Error::Control(CompileControlError::ResourceExhausted))
        ));
    }
}
#[test]
fn metadata_all_actual_small_success_and_ordinary_control_prefixes_keep_three_causes() {
    let input = raw();
    let good = decode(&input, &Control::default(), limits());
    assert!(good.0.is_ok());
    let mut bad = raw();
    bad.plan_version.clear();
    let ordinary = decode(&bad, &Control::default(), limits());
    assert!(matches!(ordinary.0, Err(Error::InvalidShape(_))));
    for (input, baseline) in [(&input, good.1), (&bad, ordinary.1)] {
        for at in 0..baseline.len() {
            for cause in CAUSES {
                let c = Control {
                    events: Mutex::default(),
                    stop: Some((at, cause.clone())),
                };
                let (result, trace) = decode(input, &c, limits());
                assert!(matches!(result,Err(Error::Control(found)) if found==cause));
                assert_eq!(trace, baseline[..=at]);
            }
        }
    }
    let source = package();
    let good = encode(&source, &Control::default(), limits());
    assert!(good.0.is_ok());
    for at in 0..good.1.len() {
        for cause in CAUSES {
            let c = Control {
                events: Mutex::default(),
                stop: Some((at, cause.clone())),
            };
            let (result, trace) = encode(&source, &c, limits());
            assert!(matches!(result,Err(Error::Control(found)) if found==cause));
            assert_eq!(trace, good.1[..=at]);
        }
    }
}
#[test]
fn metadata_parent_numeric_refusal_precedes_pending_255_late_control() {
    let input = raw();
    let source = package();
    for cause in CAUSES {
        for decode_direction in [false, true] {
            let c = Control {
                events: Mutex::default(),
                stop: Some((1, cause.clone())),
            };
            let mut work = CompileCheckpoints::try_new(
                &c,
                if decode_direction {
                    CompilePhase::Decode
                } else {
                    CompilePhase::Encode
                },
            )
            .unwrap();
            for _ in 0..255 {
                work.step().unwrap();
            }
            let mut cap = limits();
            cap.max_coexisting_source_and_request_bytes = SOURCE - 1;
            let result = if decode_direction {
                decode_package_metadata_observed(&input, SOURCE, cap, &mut |_| Ok(()), &mut work)
                    .map(|_| ())
            } else {
                encode_package_metadata_observed(&source, SOURCE, cap, &mut |_| Ok(()), &mut work)
                    .map(|_| ())
            };
            assert!(matches!(
                result,
                Err(Error::Control(CompileControlError::ResourceExhausted))
            ));
            assert_eq!(c.trace().len(), 1);
        }
    }
    let c = Control::default();
    let mut work = CompileCheckpoints::try_new(&c, CompilePhase::Decode).unwrap();
    let mut largest = 0;
    let error = decode_package_metadata_observed(
        &input,
        SOURCE,
        limits(),
        &mut |f| {
            largest = largest.max(f.coexisting_source_and_request_bytes_upper_bound);
            if largest >= SOURCE {
                Err(CompileControlError::ResourceExhausted)
            } else {
                Ok(())
            }
        },
        &mut work,
    )
    .err()
    .unwrap();
    assert_eq!(largest, SOURCE);
    assert!(matches!(
        error,
        Error::Control(CompileControlError::ResourceExhausted)
    ));
    assert_eq!(c.trace(), vec![(CompilePhase::Decode, 0)]);
}

#[test]
fn metadata_source_capacity_floor_and_arithmetic_overflow_are_checked_before_copy() {
    let mut input = raw();
    input.plan_version.reserve(10_000);
    let known = size_of::<wire::FragmentPackage>() + input.plan_version.capacity();
    for (invoice, accepted) in [(known, true), (known - 1, false)] {
        let c = Control::default();
        let mut work = CompileCheckpoints::try_new(&c, CompilePhase::Decode).unwrap();
        let result =
            decode_package_metadata_observed(&input, invoice, limits(), &mut |_| Ok(()), &mut work);
        if accepted {
            let (decoded, facts) = result.unwrap();
            assert_eq!(decoded.version.as_bytes(), &[19; 16]);
            assert_eq!(
                facts.coexisting_source_and_request_bytes_upper_bound,
                invoice
            );
        } else {
            assert!(matches!(
                result,
                Err(Error::InvalidShape(
                    "package metadata source invoice is understated"
                ))
            ));
            assert_eq!(c.trace(), vec![(CompilePhase::Decode, 0)]);
        }
    }
    for cause in CAUSES {
        let c = Control {
            events: Mutex::default(),
            stop: Some((1, cause)),
        };
        let mut work = CompileCheckpoints::try_new(&c, CompilePhase::Decode).unwrap();
        for _ in 0..255 {
            work.step().unwrap();
        }
        let result = decode_package_metadata_observed(
            &input,
            usize::MAX,
            limits(),
            &mut |_| Ok(()),
            &mut work,
        );
        assert!(matches!(
            result,
            Err(Error::Control(CompileControlError::ResourceExhausted))
        ));
        assert_eq!(c.trace(), vec![(CompilePhase::Decode, 0)]);
    }
}
