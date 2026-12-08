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
use crate::build::ValueBuilder;
use arrow_buffer::NullBuffer;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

fn view(
    rows: &[(usize, usize, usize)],
    buffers: Vec<Buffer>,
    nulls: Option<NullBuffer>,
) -> ArrayRef {
    let views = rows
        .iter()
        .map(|&(index, start, len)| {
            arrow_raw::external_view(
                ByteLayout::Utf8View,
                &buffers[index].as_slice()[start..start + len],
                index,
                start,
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    // SAFETY: test buffers contain ASCII, all ranges are in-bounds and the
    // helper checked every descriptor. The supplied bitmap has one bit/row.
    unsafe { arrow_raw::make_view_unchecked(ByteLayout::Utf8View, views.into(), buffers, nulls) }
        .unwrap()
}
fn values(array: &ArrayRef) -> Vec<Option<Vec<u8>>> {
    (0..array.len())
        .map(|row| {
            arrow_raw::byte_span(array.as_ref(), row)
                .unwrap()
                .map(|v| v.bytes().to_vec())
        })
        .collect()
}
#[test]
fn ten_thousand_references_copy_the_shared_hundred_bytes_once() {
    let buffer = Buffer::from_vec(vec![b'x'; 100]);
    let input = view(&vec![(0, 0, 100); 10000], vec![buffer.clone()], None);
    let plan = CompactPlan::plan(&input, None).unwrap();
    assert_eq!(plan.facts().copied_bytes, 100);
    assert_eq!(plan.facts().copied_ranges, 1);
    let out = plan.execute().unwrap();
    assert_eq!(out.facts.output_regions, 1);
    for row in [0, 5000, 9999] {
        assert_eq!(
            arrow_raw::byte_span(out.array.as_ref(), row)
                .unwrap()
                .unwrap()
                .bytes(),
            vec![b'x'; 100]
        );
    }
    assert_ne!(
        arrow_raw::view_parts(out.array.as_ref()).unwrap().1[0].data_ptr(),
        buffer.data_ptr()
    );
    out.array.to_data().validate_full().unwrap();
}
#[test]
fn overlapping_slices_merge_only_accessible_same_allocation_ranges() {
    let buffer = Buffer::from_vec((0..100).map(|i| b'a' + (i % 26)).collect::<Vec<_>>());
    let input = view(
        &[(0, 10, 30), (1, 10, 30)],
        vec![
            buffer.slice_with_length(0, 80),
            buffer.slice_with_length(20, 80),
        ],
        None,
    );
    let plan = CompactPlan::plan(&input, None).unwrap();
    assert_eq!(plan.facts().copied_bytes, 50);
    let out = plan.execute().unwrap();
    assert_eq!(values(&out.array), values(&input));
    let left = arrow_raw::byte_span(out.array.as_ref(), 0)
        .unwrap()
        .unwrap();
    let right = arrow_raw::byte_span(out.array.as_ref(), 1)
        .unwrap()
        .unwrap();
    let (
        arrow_raw::ByteSpan::Region {
            buffer: a,
            offset: x,
            ..
        },
        arrow_raw::ByteSpan::Region {
            buffer: b,
            offset: y,
            ..
        },
    ) = (left, right)
    else {
        panic!("external regions")
    };
    assert_eq!(a.data_ptr(), b.data_ptr());
    assert_eq!((b.ptr_offset() + y) - (a.ptr_offset() + x), 20);
}
#[test]
fn equal_bytes_from_distinct_allocations_are_independent_and_unselected_regions_retain_source() {
    let a = Buffer::from_vec(vec![b'a'; 40]);
    let b = Buffer::from_vec(vec![b'a'; 40]);
    let input = view(&[(0, 0, 30), (1, 0, 30)], vec![a.clone(), b.clone()], None);
    let all = CompactPlan::plan(&input, None).unwrap();
    assert_eq!(all.facts().copied_ranges, 2);
    assert_eq!(all.facts().copied_bytes, 60);
    let one = CompactPlan::plan(&input, Some(&[0]))
        .unwrap()
        .execute()
        .unwrap();
    assert_eq!(one.facts.retained_regions, 1);
    assert_eq!(one.facts.copied_bytes, 30);
    assert!(
        arrow_raw::view_parts(one.array.as_ref())
            .unwrap()
            .1
            .iter()
            .any(|v| v.data_ptr() == b.data_ptr())
    );
    assert_eq!(values(&one.array), values(&input));
}
#[test]
fn null_residual_views_are_legal_empty_and_inline_values_remain_inline() {
    let buffer = Buffer::from_vec(vec![b'a'; 80]);
    let input = view(
        &[(0, 0, 30), (0, 35, 30), (0, 0, 3)],
        vec![buffer],
        Some(NullBuffer::from(vec![true, false, true])),
    );
    let plan = CompactPlan::plan(&input, None).unwrap();
    assert_eq!(plan.facts().copied_bytes, 30);
    let out = plan.execute().unwrap();
    assert_eq!(values(&out.array), values(&input));
    let (views, _) = arrow_raw::view_parts(out.array.as_ref()).unwrap();
    assert_eq!(views[1], 0);
    out.array.to_data().validate_full().unwrap();
}
#[test]
fn rejected_output_and_cancelled_sort_copy_preserve_input_and_can_be_retried() {
    let buffer = Buffer::from_vec(vec![b'a'; 200000]);
    let input = view(&[(0, 0, 150000)], vec![buffer], None);
    let before = values(&input);
    let plan = CompactPlan::plan(&input, None).unwrap();
    assert!(matches!(
        plan.execute_observed(&mut |_| Err(17), &mut |_| Ok(())),
        Err(ValueFailure::Caller(17))
    ));
    let mut turns = 0;
    assert!(matches!(
        plan.execute_observed(&mut |_| Ok(()), &mut |units| {
            if units > 1 {
                turns += 1;
            }
            if turns == 2 { Err(18) } else { Ok(()) }
        }),
        Err(ValueFailure::Caller(18))
    ));
    assert_eq!(values(&input), before);
    assert_eq!(values(&plan.execute().unwrap().array), before);
    let many = view(
        &(0..4096).rev().map(|i| (0, i * 20, 20)).collect::<Vec<_>>(),
        vec![Buffer::from_vec(vec![b'b'; 4096 * 20])],
        None,
    );
    let mut sort_turn = false;
    assert!(matches!(
        CompactPlan::plan_observed(&many, None, &mut |_| Ok(()), &mut |units| {
            if units >= SORT_RUN {
                sort_turn = true;
                Err(19)
            } else {
                Ok(())
            }
        }),
        Err(ValueFailure::Caller(19))
    ));
    assert!(sort_turn);
    assert_eq!(values(&many).len(), 4096);
}
#[test]
fn copied_output_does_not_claim_source_released_before_last_external_alias() {
    let drops = Arc::new(AtomicUsize::new(0));
    let source = arrow_raw::tracked_string_source(&["one longer source string"], drops.clone());
    let mut builder = ValueBuilder::new(ByteLayout::Utf8View);
    builder
        .append_array_value(
            source.as_ref(),
            0,
            &mut |_| Ok::<_, Infallible>(()),
            &mut |_| Ok::<_, Infallible>(()),
        )
        .unwrap();
    let input = builder.finish().unwrap().array;
    drop(source);
    let alias = input.clone();
    let plan = CompactPlan::plan(&input, None).unwrap();
    let output = plan.execute().unwrap();
    drop(plan);
    let joint = super::CompactViewLeaves::plan_observed(
        std::slice::from_ref(&input),
        |_| crate::storage::OwnerFacts::default(),
        &mut |_| Ok::<_, Infallible>(()),
        &mut |_| Ok(()),
    )
    .unwrap();
    assert_eq!(joint.geometry().backing_capacity, None);
    let joint_output = joint
        .execute_observed(
            super::ViewBackingRetention::CopyReferenced,
            &mut |_| Ok::<_, Infallible>(()),
            &mut |_| Ok(()),
        )
        .unwrap();
    drop(joint);
    drop(input);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drop(alias);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert_eq!(values(&joint_output[0]), values(&output.array));
    assert_eq!(
        values(&output.array),
        vec![Some(b"one longer source string".to_vec())]
    );
}
#[test]
fn cancelling_planning_scratch_has_no_output_and_the_same_source_remains_usable() {
    let source = view(&[(0, 0, 30)], vec![Buffer::from_vec(vec![b'a'; 30])], None);
    assert!(matches!(
        CompactPlan::plan_observed(&source, None, &mut |_| Err(41), &mut |_| Ok(())),
        Err(ValueFailure::Caller(41))
    ));
    assert_eq!(
        values(
            &CompactPlan::plan(&source, None)
                .unwrap()
                .execute()
                .unwrap()
                .array
        ),
        values(&source)
    );
}

#[test]
fn planned_address_limits_distinguish_single_output_from_minimum_value() {
    let limit = i32::MAX as usize;
    validate_region_count(limit + 1).unwrap();
    validate_address(ByteLayout::Utf8View, limit, limit).unwrap();
    for (error, boundary, code) in [
        (
            validate_region_count(limit + 2).unwrap_err(),
            RepresentationBoundary::SingleOutput,
            7,
        ),
        (
            validate_address(ByteLayout::Utf8View, 13, limit + 1).unwrap_err(),
            RepresentationBoundary::SingleOutput,
            8,
        ),
        (
            validate_address(ByteLayout::Utf8View, limit + 1, 0).unwrap_err(),
            RepresentationBoundary::MinimumUnit,
            3,
        ),
    ] {
        let ValueError::Representation(facts) = error else {
            panic!("representation fact")
        };
        assert_eq!(facts.boundary, boundary);
        assert_eq!(facts.layout.code.get(), code);
    }
}

fn standard_fixture_owner(buffer: &Buffer) -> crate::storage::OwnerFacts {
    crate::storage::OwnerFacts {
        source: Some("test-owned standard Arrow allocation"),
        full_capacity: Some(buffer.capacity()),
    }
}

#[test]
fn joint_compaction_copies_same_source_range_once_across_all_leaves() {
    use super::{CompactViewLeaves, ViewBackingRetention};

    let original = Buffer::from_vec(vec![b'x'; 65_536]);
    let inputs: Vec<_> = (0..4)
        .map(|_| view(&[(0, 1024, 1024)], vec![original.clone()], None))
        .collect();
    let plan = CompactViewLeaves::plan_observed(
        &inputs,
        standard_fixture_owner,
        &mut |_| Ok::<_, u8>(()),
        &mut |_| Ok(()),
    )
    .unwrap();
    assert_eq!(plan.geometry().backing_capacity, Some(65_536));
    assert_eq!(plan.geometry().referenced_bytes, 1024);

    assert!(matches!(
        plan.execute_observed(
            ViewBackingRetention::CopyReferenced,
            &mut |layout| if layout.size() == 1024 {
                Err(11u8)
            } else {
                Ok(())
            },
            &mut |_| Ok(()),
        ),
        Err(ValueFailure::Caller(11))
    ));
    let output = plan
        .execute_observed(
            ViewBackingRetention::CopyReferenced,
            &mut |_| Ok::<_, Infallible>(()),
            &mut |_| Ok(()),
        )
        .unwrap();
    let first = &arrow_raw::view_parts(output[0].as_ref()).unwrap().1[0];
    assert_ne!(first.data_ptr(), original.data_ptr());
    assert_eq!(first.capacity(), 1024);
    for (input, result) in inputs.iter().zip(&output) {
        let (_, body) = arrow_raw::view_parts(result.as_ref()).unwrap();
        assert_eq!(body.len(), 1);
        assert_eq!(body[0].data_ptr(), first.data_ptr());
        assert_eq!(values(result), values(input));
    }
    let geometry = CompactViewLeaves::plan_observed(
        &output,
        standard_fixture_owner,
        &mut |_| Ok::<_, Infallible>(()),
        &mut |_| Ok(()),
    )
    .unwrap()
    .geometry();
    assert_eq!(geometry.backing_capacity, Some(1024));
    assert_eq!(geometry.referenced_bytes, 1024);
}

#[test]
fn joint_compaction_shares_selected_dictionary_bottom_across_columns() {
    use crate::{
        control::{global_growth, uncontrolled},
        storage::OwnerFacts,
    };
    use arrow_array::{DictionaryArray, Int32Array, StringArray, types::Int32Type};
    use arrow_buffer::OffsetBuffer;

    let body = Buffer::from_vec(vec![b'x'; 256]);
    let bottom = Arc::new(StringArray::new(
        OffsetBuffer::new(vec![0, 96, 96, 128, 256].into()),
        body.clone(),
        Some(NullBuffer::from(vec![true, false, true, true])),
    )) as ArrayRef;
    let make = |keys| {
        Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from(keys),
            bottom.clone(),
        )) as ArrayRef
    };
    let left = make(vec![Some(2), None, Some(2)]);
    let right = make(vec![Some(1), Some(2), Some(1)]);
    let overlapping = view(&[(0, 112, 16)], vec![body.clone()], None);
    let input = [left, overlapping, right];
    let plan = CompactViewLeaves::plan_observed(
        &input,
        |region| OwnerFacts {
            source: Some("fixture"),
            full_capacity: Some(region.capacity()),
        },
        &mut global_growth,
        &mut uncontrolled,
    )
    .unwrap();
    assert_eq!(plan.geometry().backing_capacity, Some(256));
    assert_eq!(plan.geometry().referenced_bytes, 32);
    assert_eq!(plan.copied_body_bytes(), 32);
    let output = plan
        .execute_observed(
            ViewBackingRetention::CopyReferenced,
            &mut global_growth,
            &mut uncontrolled,
        )
        .unwrap();
    let left = output[0]
        .as_any()
        .downcast_ref::<DictionaryArray<Int32Type>>()
        .unwrap();
    let right = output[2]
        .as_any()
        .downcast_ref::<DictionaryArray<Int32Type>>()
        .unwrap();
    assert!(Arc::ptr_eq(left.values(), right.values()));
    assert_eq!(
        left.keys_iter().collect::<Vec<_>>(),
        [Some(1), None, Some(1)]
    );
    assert_eq!(
        right.keys_iter().collect::<Vec<_>>(),
        [Some(0), Some(1), Some(0)]
    );
    assert_eq!(values(left.values()), [None, Some(vec![b'x'; 32])]);
    let new_body = left
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
        .values();
    assert_eq!(new_body.len(), 32);
    assert_ne!(body.data_ptr(), new_body.data_ptr());
    assert_eq!(values(&input[1]), values(&output[1]));
    assert_eq!(
        arrow_raw::view_parts(output[1].as_ref()).unwrap().1[0].data_ptr(),
        new_body.data_ptr(),
    );
}

#[test]
fn joint_compaction_merges_overlaps_and_trims_unused_rows_and_buffer_tables() {
    use super::{CompactViewLeaves, ViewBackingRetention};

    let original = Buffer::from_vec(vec![b'x'; 2048]);
    let unused = Buffer::from_vec(vec![b'y'; 4096]);
    let first = view(
        &[(0, 0, 1024), (1, 0, 1024)],
        vec![original.clone(), unused],
        Some(NullBuffer::from(vec![true, false])),
    );
    let second = view(&[(0, 512, 1024)], vec![original.clone()], None);
    let inputs = [first, second];
    let plan = CompactViewLeaves::plan_observed(
        &inputs,
        standard_fixture_owner,
        &mut |_| Ok::<_, Infallible>(()),
        &mut |_| Ok(()),
    )
    .unwrap();
    assert_eq!(plan.geometry().backing_capacity, Some(6144));
    assert_eq!(plan.geometry().referenced_bytes, 1536);

    let borrowed = plan
        .execute_observed(
            ViewBackingRetention::BorrowUsed,
            &mut |_| Ok::<_, Infallible>(()),
            &mut |_| Ok(()),
        )
        .unwrap();
    let copied = plan
        .execute_observed(
            ViewBackingRetention::CopyReferenced,
            &mut |_| Ok::<_, Infallible>(()),
            &mut |_| Ok(()),
        )
        .unwrap();
    for (index, input) in inputs.iter().enumerate() {
        assert_eq!(values(&borrowed[index]), values(input));
        assert_eq!(values(&copied[index]), values(input));
        let (_, borrowed_body) = arrow_raw::view_parts(borrowed[index].as_ref()).unwrap();
        assert_eq!(borrowed_body.len(), 1);
        assert_eq!(borrowed_body[0].data_ptr(), original.data_ptr());
        let (_, copied_body) = arrow_raw::view_parts(copied[index].as_ref()).unwrap();
        assert_eq!(copied_body.len(), 1);
        assert_eq!(copied_body[0].capacity(), 1536);
    }
    assert_eq!(copied[0].null_count(), 1);
    let original_nulls = inputs[0].nulls().unwrap().buffer();
    let output_nulls = copied[0].nulls().unwrap().buffer();
    assert_ne!(output_nulls.data_ptr(), original_nulls.data_ptr());
}

#[test]
fn joint_compaction_packs_disjoint_ranges_without_copying_gaps() {
    const ROWS: usize = 256;
    const WIDTH: usize = 24;
    let mut source = Vec::new();
    let mut selected = Vec::new();
    for row in 0..ROWS {
        selected.push((0, source.len(), WIDTH));
        source.extend([b'a' + (row % 26) as u8; WIDTH]);
        source.extend([b'!'; WIDTH]);
    }
    let original = Buffer::from_vec(source);
    let inputs = [
        view(&selected[..ROWS / 2], vec![original.clone()], None),
        view(&selected[ROWS / 2..], vec![original.clone()], None),
    ];
    let plan = CompactViewLeaves::plan_observed(
        &inputs,
        standard_fixture_owner,
        &mut |_| Ok::<_, Infallible>(()),
        &mut |_| Ok(()),
    )
    .unwrap();
    assert_eq!(plan.geometry().referenced_bytes, (ROWS * WIDTH) as u128);
    let output = plan
        .execute_observed(
            ViewBackingRetention::CopyReferenced,
            &mut |_| Ok::<_, Infallible>(()),
            &mut |_| Ok(()),
        )
        .unwrap();
    let body = arrow_raw::view_parts(output[0].as_ref()).unwrap().1[0].clone();
    assert_ne!(body.data_ptr(), original.data_ptr());
    assert_eq!(body.capacity(), ROWS * WIDTH);
    assert!(!body.as_slice().contains(&b'!'));
    for (input, compacted) in inputs.iter().zip(&output) {
        let buffers = arrow_raw::view_parts(compacted.as_ref()).unwrap().1;
        assert_eq!(buffers, std::slice::from_ref(&body));
        assert_eq!(buffers[0].data_ptr(), body.data_ptr());
        assert_eq!(values(input), values(compacted));
        compacted.to_data().validate_full().unwrap();
    }
    let final_geometry = CompactViewLeaves::plan_observed(
        &output,
        standard_fixture_owner,
        &mut |_| Ok::<_, Infallible>(()),
        &mut |_| Ok(()),
    )
    .unwrap()
    .geometry();
    assert_eq!(
        final_geometry.backing_capacity,
        Some((ROWS * WIDTH) as u128)
    );
    assert_eq!(final_geometry.referenced_bytes, (ROWS * WIDTH) as u128);
}
