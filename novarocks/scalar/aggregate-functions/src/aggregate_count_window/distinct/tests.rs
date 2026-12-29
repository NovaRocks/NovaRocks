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

use super::*;
use crate::aggregate_fold_tests;
use crate::aggregate_n_largeint_resources::tests::{Host, clean, control};
use crate::aggregate_window_adapter::stream::tests::{
    Segments, controlled_step, frame, start_checked,
};
use arrow_array::{ArrayRef, BooleanArray, Int64Array};
use novarocks_functions::testkit::output_contract::assert_window;
use novarocks_scalar_types::WindowFrameExclusion;

fn kernel(name: &str, values: &ArrayRef) -> Arc<dyn PreparedWindowKernel> {
    let ty = FunctionValueType::from_legacy_declared_projection(values.data_type().clone(), true);
    let PreparedPureKernel::Window(kernel) = aggregate_fold_tests::prepare(name, &[ty], true, true)
    else {
        panic!("expected a prepared window")
    };
    kernel
}

fn series(
    name: &str,
    values: &ArrayRef,
    ranges: &[(usize, usize)],
    width: usize,
) -> (Vec<i64>, usize) {
    let host = Arc::new(Host::default());
    let control = control(&host, None);
    let view = Segments::new(std::slice::from_ref(values), &[], width);
    let mut cursor = start_checked(
        kernel(name, values),
        WindowInvocationContext::partition(0, 0),
        WindowClass::Partition,
        host.clone(),
        &control,
    )
    .unwrap();
    let mut results = Vec::new();
    for (i, &(start, end)) in ranges.iter().enumerate() {
        let row = frame(i, start, end, WindowFrameExclusion::NoOthers);
        let WindowRowResult::Int64(value) =
            controlled_step(cursor.as_mut(), &view, row, &control).unwrap()
        else {
            panic!("expected bigint")
        };
        results.push(value);
    }
    drop(cursor);
    clean(&host);
    (results, view.reads.get())
}

#[test]
fn cumulative_and_rolling_counts_are_independent_at_every_batch_boundary() {
    let users: ArrayRef = Arc::new(Int64Array::from(vec![
        Some(1),
        Some(2),
        Some(1),
        Some(3),
        Some(3),
        None,
    ]));
    let paid: ArrayRef = Arc::new(BooleanArray::from(vec![
        Some(true),
        Some(true),
        Some(false),
        None,
        Some(false),
        Some(true),
    ]));
    let prefix = [(0, 1), (0, 2), (0, 3), (0, 4), (0, 5), (0, 6)];
    let rolling = [(0, 1), (0, 2), (0, 3), (1, 4), (2, 5), (3, 6)];
    for width in 1..=6 {
        assert_eq!(
            series("count", &users, &prefix, width),
            (vec![1, 2, 2, 3, 3, 3], 6)
        );
        assert_eq!(
            series("count", &users, &rolling, width),
            (vec![1, 2, 2, 3, 2, 1], 9)
        );
        assert_eq!(
            series("count_if", &paid, &rolling, width).0,
            [1, 1, 1, 1, 0, 1]
        );
    }
}

#[test]
fn complete_partition_and_segmented_input_have_the_same_empty_and_rebuilt_frames() {
    let values: ArrayRef = Arc::new(Int64Array::from(vec![
        Some(1),
        Some(1),
        None,
        Some(2),
        Some(3),
        None,
    ]));
    let ranges = [(0, 0), (0, 2), (4, 6), (0, 5), (2, 3), (2, 3)];
    let expected = [0, 1, 1, 3, 0, 0];
    assert_eq!(series("count", &values, &ranges, 1).0, expected);
    let host = Arc::new(Host::default());
    let control = control(&host, None);
    let prepared = kernel("count", &values);
    let args = [EvaluatedArgument::Column(&values)];
    let full =
        FullPartitionWindowInput::try_new(prepared.contract(), 6, &args, &[], &control).unwrap();
    let peers = [WindowRowRange { start: 0, end: 6 }];
    let frames = ranges.map(|(start, end)| WindowRowRange { start, end });
    let input = WindowPartitionInput::try_new(full, &peers, &frames, &control).unwrap();
    let mut partition = prepared
        .clone()
        .begin_partition_evaluated(
            input,
            WindowInvocationContext::partition(0, 0),
            Some(host.clone()),
            &control,
        )
        .unwrap();
    let (_, out, _) = partition
        .evaluate(Selection::all(6), 6, &control)
        .inspect(|out| assert_window(prepared.contract(), out))
        .unwrap()
        .into_parts();
    assert_eq!(out.as_ref(), &Int64Array::from(expected.to_vec()));
    partition.finish(&control).unwrap();
    drop(partition);
    clean(&host);
}

#[test]
fn actual_exclusions_rebuild_from_retained_rows_only() {
    let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 1, 2, 3]));
    let host = Arc::new(Host::default());
    let control = control(&host, None);
    let mut cursor = start_checked(
        kernel("count", &values),
        WindowInvocationContext::partition(0, 0),
        WindowClass::Partition,
        host.clone(),
        &control,
    )
    .unwrap();
    let view = Segments::new(&[values], &[], 1);
    for (i, expect) in [3, 3, 2, 2].into_iter().enumerate() {
        let row = frame(i, 0, 4, WindowFrameExclusion::CurrentRow);
        assert!(
            matches!(controlled_step(cursor.as_mut(),&view,row,&control).unwrap(),WindowRowResult::Int64(n) if n==expect)
        );
    }
    assert_eq!(view.reads.get(), 12);
    drop(cursor);
    clean(&host);
}

#[test]
fn dynamic_frames_match_direct_enumeration_across_peer_exclusions() {
    use WindowFrameExclusion::*;
    let inputs = [
        Some(1),
        Some(2),
        None,
        Some(1),
        Some(3),
        Some(3),
        Some(2),
        None,
    ];
    let values: ArrayRef = Arc::new(Int64Array::from(inputs.to_vec()));
    let ranges = [
        (0, 3),
        (0, 5),
        (1, 5),
        (0, 8),
        (4, 4),
        (2, 6),
        (3, 8),
        (0, 8),
    ];
    let view = Segments::new(std::slice::from_ref(&values), &[], 3);
    for exclusion in [NoOthers, CurrentRow, Group, Ties] {
        let host = Arc::new(Host::default());
        let checks = control(&host, None);
        let mut cursor = start_checked(
            kernel("count", &values),
            WindowInvocationContext::partition(0, 0),
            WindowClass::Partition,
            host.clone(),
            &checks,
        )
        .unwrap();
        for (position, (start, end)) in ranges.into_iter().enumerate() {
            let peer = WindowRowRange {
                start: position / 2 * 2,
                end: position / 2 * 2 + 2,
            };
            let row = WindowRow {
                position,
                peer,
                peer_ordinal: position / 2,
                frame: WindowFrameRows::resolve(
                    WindowRowRange { start, end },
                    peer,
                    position,
                    exclusion,
                ),
            };
            let expected = (start..end)
                .filter(|&i| match exclusion {
                    NoOthers => true,
                    CurrentRow => i != position,
                    Group => i / 2 != position / 2,
                    Ties => i == position || i / 2 != position / 2,
                })
                .filter_map(|i| inputs[i])
                .collect::<std::collections::BTreeSet<_>>();
            let WindowRowResult::Int64(actual) =
                controlled_step(cursor.as_mut(), &view, row, &checks).unwrap()
            else {
                panic!("expected bigint")
            };
            assert_eq!(actual, expected.len() as i64, "{exclusion:?} at {position}");
        }
        drop(cursor);
        clean(&host);
    }
}

#[test]
fn disjoint_frames_skip_the_gap_and_a_yield_after_removal_does_not_repeat_it() {
    let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6]));
    let host = Arc::new(Host::default());
    let control = control(&host, None);
    let mut cursor = start_checked(
        kernel("count", &values),
        WindowInvocationContext::partition(0, 0),
        WindowClass::Partition,
        host.clone(),
        &control,
    )
    .unwrap();
    let view = Segments::new(&[values], &[], 2);
    let make = |p, start, end| frame(p, start, end, WindowFrameExclusion::NoOthers);
    assert!(matches!(
        controlled_step(cursor.as_mut(), &view, make(0, 0, 2), &control).unwrap(),
        WindowRowResult::Int64(2)
    ));
    let moved = make(1, 1, 3);
    assert!(matches!(
        cursor
            .advance(&view, moved, &mut WindowWork::new(&mut |_| 0), &control)
            .unwrap(),
        WindowProgress::Pending
    ));
    assert_eq!(view.reads.get(), 3);
    assert!(matches!(
        controlled_step(cursor.as_mut(), &view, moved, &control).unwrap(),
        WindowRowResult::Int64(2)
    ));
    assert_eq!(view.reads.get(), 4);
    for row in [make(2, 4, 6), make(3, 4, 6)] {
        assert!(matches!(
            controlled_step(cursor.as_mut(), &view, row, &control).unwrap(),
            WindowRowResult::Int64(2)
        ));
    }
    assert_eq!(view.reads.get(), 8);
    drop(cursor);
    clean(&host);
}

#[test]
fn wide_monotone_frames_pay_for_entering_and_leaving_rows_only() {
    for n in [512usize, 1024] {
        let values: ArrayRef = Arc::new(Int64Array::from_iter_values(
            (0..n).map(|i| (i % 13) as i64),
        ));
        for width in [1, n / 2] {
            let ranges = (1..=n)
                .map(|end| (end.saturating_sub(width), end))
                .collect::<Vec<_>>();
            let (result, reads) = series("count", &values, &ranges, 31);
            assert_eq!(reads, n + (n - width));
            for (i, actual) in result.into_iter().enumerate() {
                assert_eq!(actual, (i + 1).min(width).min(13) as i64);
            }
        }
    }
}

#[test]
fn prefix_releases_input_and_interrupted_updates_release_allocations() {
    for cancel in [true, false] {
        let host = Arc::new(Host::default());
        let checks = control(&host, None);
        let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 1, 2]));
        let mut cursor = start_checked(
            kernel("count", &values),
            WindowInvocationContext::partition(0, 0),
            WindowClass::Row { following: 0 },
            host.clone(),
            &checks,
        )
        .unwrap();
        let view = Segments::new(&[values], &[], 1);
        let first = frame(0, 0, 1, WindowFrameExclusion::NoOthers);
        controlled_step(cursor.as_mut(), &view, first, &checks).unwrap();
        assert_eq!(cursor.history(WindowArgument::Logical(0)).from, Some(1));
        let second = frame(1, 0, 2, WindowFrameExclusion::NoOthers);
        let outcome = if cancel {
            let stop = control(&host, Some((0, KernelFailure::Cancelled)));
            controlled_step(cursor.as_mut(), &view, second, &stop)
        } else {
            let next = host.ledger.lock().unwrap().typed_attempts;
            *host.armed_typed.lock().unwrap() = Some((next, KernelFailure::ResourceExhausted));
            controlled_step(cursor.as_mut(), &view, second, &checks)
        };
        if cancel {
            assert!(matches!(
                outcome,
                Err(WindowEvaluationFailure::Kernel(KernelFailure::Cancelled))
            ));
        } else {
            assert!(matches!(
                outcome,
                Err(WindowEvaluationFailure::Kernel(
                    KernelFailure::ResourceExhausted
                ))
            ));
        }
        drop(cursor);
        clean(&host);
    }
}

#[test]
fn dictionary_nulls_and_independent_variant_occurrences_leave_by_position() {
    use arrow_array::{
        DictionaryArray, Int32Array, LargeBinaryArray, StringArray, types::Int32Type,
    };
    use arrow_schema::DataType;
    use novarocks_scalar_types::ValueLogicalType;
    let dict: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(0), Some(1), None, Some(2), Some(0)]),
            Arc::new(StringArray::from(vec![Some("x"), None, Some("x")])),
        )
        .unwrap(),
    );
    let mut nan = 12u32.to_le_bytes().to_vec();
    nan.extend_from_slice(&[1, 0, 0, 7 << 2]);
    nan.extend_from_slice(&f64::NAN.to_le_bytes());
    let nan = Some(nan.as_slice());
    let variants: ArrayRef = Arc::new(LargeBinaryArray::from(vec![nan, nan, None, nan, None]));
    let variant = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Variant,
    )
    .unwrap();
    for (ty, values, expected) in [
        (
            FunctionValueType::new(DataType::Utf8, true),
            dict,
            [1, 1, 0, 1, 1],
        ),
        (variant, variants, [1, 2, 1, 1, 1]),
    ] {
        let host = Arc::new(Host::default());
        let checks = control(&host, None);
        let PreparedPureKernel::Window(kernel) =
            aggregate_fold_tests::prepare("count", &[ty], true, true)
        else {
            panic!()
        };
        let mut cursor = start_checked(
            kernel,
            WindowInvocationContext::partition(0, 0),
            WindowClass::Partition,
            host.clone(),
            &checks,
        )
        .unwrap();
        let view = Segments::new(&[values], &[], 2);
        for (i, expected) in expected.into_iter().enumerate() {
            let row = frame(
                i,
                i.saturating_sub(1),
                i + 1,
                WindowFrameExclusion::NoOthers,
            );
            assert!(
                matches!(controlled_step(cursor.as_mut(),&view,row,&checks).unwrap(),WindowRowResult::Int64(n) if n==expected)
            );
        }
        drop(cursor);
        clean(&host);
    }
}
