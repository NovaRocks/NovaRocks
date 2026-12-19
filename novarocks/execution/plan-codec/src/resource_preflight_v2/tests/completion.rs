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

//! The private finish step must flush ordinary outcomes, including schema errors,
//! and preserve a prior control refusal without invoking a later checkpoint.

use super::super::{
    DecodeProjectionLimits, DecodeResourceProjection, DecodeResourceUsage,
    FragmentDecodeResourceModel, ResourceCursorStatus, ResourceModelError, finish,
    testkit::{
        CallerControl as Control, caller_model as model, causes, length_delimited as ld, limits,
        project_with_snapshots, varint, wide,
    },
};
use novarocks_scalar_types::{CompileCheckpoints, CompileControlError, CompilePhase};
use prost::encoding::{WireType, encode_key};
use std::mem::size_of;

fn complete(
    model: &FragmentDecodeResourceModel,
    raw: &[u8],
    limits: DecodeProjectionLimits,
    control: &Control,
    snapshots: &mut Vec<DecodeResourceUsage>,
) -> Result<DecodeResourceProjection, ResourceModelError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Decode)?;
    let result = project_with_snapshots(model, raw, limits, snapshots, &mut work);
    finish(work, result)
}

#[test]
fn caller_owns_entry_and_tail_and_every_real_small_callback_preserves_first_cause() {
    let model = model();
    for raw in [ld(1, b"real payload"), vec![0x0a, 0x08, 1]] {
        let baseline = Control::default();
        let mut work = CompileCheckpoints::try_new(&baseline, CompilePhase::Decode).unwrap();
        let projection = model
            .preflight_in(&raw, limits(), &mut |_| Ok(()), &mut work)
            .unwrap();
        assert_eq!(baseline.trace(), vec![(CompilePhase::Decode, 0)]);
        assert!(projection.usage.field_occurrences > 0);
        work.finish().unwrap();
        let trace = baseline.trace();
        for at in 0..trace.len() {
            for cause in causes() {
                let control = Control::refusing(at, cause.clone());
                assert_eq!(
                    complete(&model, &raw, limits(), &control, &mut Vec::new()),
                    Err(ResourceModelError::Control(cause))
                );
                assert_eq!(control.trace(), trace[..=at]);
            }
        }
    }
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
    let mut bad = limits();
    bad.max_wire_depth = 101;
    assert!(matches!(
        model.preflight_in(&[], bad, &mut |_| Ok(()), &mut work),
        Err(ResourceModelError::Schema(_))
    ));
    assert_eq!(control.trace(), vec![(CompilePhase::Decode, 0)]);
    work.finish().unwrap();
    assert_eq!(
        control.trace(),
        vec![(CompilePhase::Decode, 0), (CompilePhase::Decode, 0)]
    );
    for at in 0..2 {
        for cause in causes() {
            let refused = Control::refusing(at, cause.clone());
            assert_eq!(
                complete(&model, &[], bad, &refused, &mut Vec::new()),
                Err(ResourceModelError::Control(cause))
            );
            assert_eq!(refused.trace(), control.trace()[..=at]);
        }
    }
}

#[test]
fn all_original_numeric_axes_are_primary_before_late_control_and_parent_refusal() {
    let model = model();
    // A nested Fragment.id exercises depth and scalar counters, while the
    // package plan identity also exercises copied and retained bytes.
    let mut raw = ld(3, &varint(1, 9));
    raw.extend(ld(1, &[7; 16]));
    let usage = complete(&model, &raw, limits(), &Control::default(), &mut Vec::new())
        .unwrap()
        .usage;
    for axis in 0..8 {
        let mut bound = limits();
        match axis {
            0 => bound.max_input_bytes = raw.len() - 1,
            1 => bound.max_requested_heap_bytes = usage.cumulative_requested_heap_bytes_upper - 1,
            2 => bound.max_message_occurrences = usage.message_occurrences - 1,
            3 => bound.max_scalar_elements = usage.scalar_elements - 1,
            4 => bound.max_field_occurrences = usage.field_occurrences - 1,
            5 => bound.max_copied_bytes = usage.copied_bytes_upper - 1,
            6 => bound.max_initialization_bytes = usage.initialization_bytes_upper - 1,
            _ => bound.max_wire_depth = 0,
        }
        assert!(matches!(
            model.preflight(&raw, bound, &Control::default()),
            Err(ResourceModelError::Limit(_))
        ));
        for cause in causes() {
            let control = Control::refusing(1, cause);
            assert_eq!(
                complete(&model, &raw, bound, &control, &mut Vec::new()),
                Err(ResourceModelError::Control(
                    CompileControlError::ResourceExhausted
                ))
            );
            assert_eq!(control.trace(), vec![(CompilePhase::Decode, 0)]);
        }
    }
    for cause in causes() {
        let control = Control::default();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
        let mut calls = 0;
        assert_eq!(
            model.preflight_in(
                &raw,
                limits(),
                &mut |_| {
                    calls += 1;
                    Err(cause.clone())
                },
                &mut work
            ),
            Err(ResourceModelError::Control(cause))
        );
        assert_eq!(calls, 1);
        assert_eq!(control.trace(), vec![(CompilePhase::Decode, 0)]);
    }
}

#[test]
fn captured_payload_known_request_refuses_before_real_fixed_progress_at_256() {
    let model = model();
    let mut raw = Vec::new();
    // Each real unknown-varint occurrence uses loop/key/scalar three original
    // steps. 84 such fields plus payload loop/key/length leave pending255.
    for _ in 0..84 {
        raw.extend(varint(9900, 1));
    }
    raw.extend(ld(1, &[5; 16]));
    let baseline = Control::default();
    let usage = complete(&model, &raw, limits(), &baseline, &mut Vec::new())
        .unwrap()
        .usage;
    assert_eq!(
        baseline.trace(),
        vec![
            (CompilePhase::Decode, 0),
            (CompilePhase::Decode, 256),
            (CompilePhase::Decode, 1)
        ]
    );
    let bound = DecodeProjectionLimits {
        max_requested_heap_bytes: usage.cumulative_requested_heap_bytes_upper - 1,
        ..limits()
    };
    for cause in causes() {
        let control = Control::refusing(1, cause);
        assert_eq!(
            complete(&model, &raw, bound, &control, &mut Vec::new()),
            Err(ResourceModelError::Control(
                CompileControlError::ResourceExhausted
            ))
        );
        assert_eq!(control.trace(), vec![(CompilePhase::Decode, 0)]);
    }
}

#[test]
fn real_320_message_occurrences_keep_monotonic_snapshots_and_actual_quantum() {
    let model = model();
    let raw = wide();
    let baseline = Control::default();
    let mut snapshots = Vec::new();
    let projected = complete(&model, &raw, limits(), &baseline, &mut snapshots).unwrap();
    assert_eq!(projected.usage.message_occurrences, 322);
    assert_eq!(projected.usage.field_occurrences, 321);
    assert_eq!(snapshots.last(), Some(&projected.usage));
    for pair in snapshots.windows(2) {
        assert!(pair[0].message_occurrences <= pair[1].message_occurrences);
        assert!(
            pair[0].cumulative_requested_heap_bytes_upper
                <= pair[1].cumulative_requested_heap_bytes_upper
        );
        assert!(pair[0].initialization_bytes_upper <= pair[1].initialization_bytes_upper);
    }
    let trace = baseline.trace();
    assert!(trace.iter().any(|(_, n)| *n == 256));
    for at in [0, 1, trace.len() - 1] {
        for cause in causes() {
            let control = Control::refusing(at, cause.clone());
            assert_eq!(
                complete(&model, &raw, limits(), &control, &mut Vec::new()),
                Err(ResourceModelError::Control(cause))
            );
            assert_eq!(control.trace(), trace[..=at]);
        }
    }
}

#[test]
fn typed_writer_references_charge_each_known_raw_scalar_and_optional_wrapper() {
    use novarocks_proto::physical_package_v2 as wire;
    let model = model();
    // Independent actual wire paths from FragmentPackage to each inline
    // reference owner. IDs are sparse references, never allocation lengths.
    for (path, tag, inline) in [
        (
            &[20, 4, 1, 1][..],
            4,
            size_of::<wire::ConnectorWriteFieldBinding>(),
        ),
        (
            &[3, 5, 23, 1, 3][..],
            3,
            size_of::<wire::ChangeAssignment>(),
        ),
        (
            &[3, 5, 23, 1, 3][..],
            4,
            size_of::<wire::ChangeAssignment>(),
        ),
        (&[3, 5, 25, 5][..], 6, size_of::<wire::WriterTargetField>()),
        (&[3, 5, 25, 5][..], 7, size_of::<wire::WriterTargetField>()),
    ] {
        let wrap = |mut payload: Vec<u8>| {
            for &tag in path.iter().rev() {
                payload = ld(tag, &payload);
            }
            payload
        };
        let empty = model
            .preflight(&wrap(Vec::new()), limits(), &Control::default())
            .unwrap()
            .usage;
        let mut payload = Vec::new();
        for id in [0, u32::MAX, 0] {
            payload.extend(varint(tag, u64::from(id)));
        }
        let raw = wrap(payload.clone());
        let full = model
            .preflight(&raw, limits(), &Control::default())
            .unwrap();
        assert_eq!(full.status, ResourceCursorStatus::Complete);
        assert_eq!(full.usage.message_occurrences, path.len() + 1);
        assert_eq!(full.usage.scalar_elements, 3);
        assert_eq!(full.usage.field_occurrences, path.len() + 3);
        assert_eq!(
            full.usage.initialization_bytes_upper - empty.initialization_bytes_upper,
            3 * (inline + size_of::<Option<u32>>())
        );
        for axis in 0..3 {
            let mut bound = limits();
            match axis {
                0 => bound.max_scalar_elements = 2,
                1 => bound.max_field_occurrences = path.len() + 2,
                _ => bound.max_initialization_bytes = full.usage.initialization_bytes_upper - 1,
            }
            for cause in causes() {
                let control = Control::refusing(1, cause);
                assert_eq!(
                    complete(&model, &raw, bound, &control, &mut Vec::new()),
                    Err(ResourceModelError::Control(
                        CompileControlError::ResourceExhausted
                    ))
                );
                assert_eq!(control.trace(), vec![(CompilePhase::Decode, 0)]);
            }
        }
        // A recognized scalar's original charges survive its malformed value.
        encode_key(tag, WireType::Varint, &mut payload);
        let prefix = model
            .preflight(&wrap(payload), limits(), &Control::default())
            .unwrap();
        assert_eq!(prefix.status, ResourceCursorStatus::MalformedPrefix);
        assert_eq!(prefix.usage.scalar_elements, 4);
        assert_eq!(prefix.usage.field_occurrences, path.len() + 4);
    }
}
