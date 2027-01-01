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

//! The same installed kernels run against one segment and against unrelated
//! Arrow origins. Every visit after the first can suspend each phase.

use super::*;
use crate::aggregate_window_adapter::stream::tests::{
    Segments, controlled_step, frame, start_checked,
};

mod by;

fn step(
    cursor: &mut dyn WindowRowCursor,
    view: &Segments,
    row: WindowRow,
) -> Result<WindowRowResult, WindowEvaluationFailure> {
    let control = Control::default();
    controlled_step(cursor, view, row, &control)
}

fn i64_value(result: WindowRowResult) -> Option<i64> {
    match result {
        WindowRowResult::Int64(value) => Some(value),
        WindowRowResult::Value(array) => {
            let values = array.as_any().downcast_ref::<Int64Array>().unwrap();
            assert_eq!(values.len(), 1);
            (!values.is_null(0)).then(|| values.value(0))
        }
        other => panic!("unexpected output {other:?}"),
    }
}

fn start(
    kernel: Arc<dyn PreparedWindowKernel>,
    class: WindowClass,
    host: &Arc<TrackedHost>,
) -> Box<dyn WindowRowCursor> {
    start_checked(
        kernel,
        WindowInvocationContext::partition(1, 2),
        class,
        host.clone(),
        &Control::default(),
    )
    .unwrap()
}

#[test]
fn distinct_text_extrema_keep_the_first_live_source_across_segments() {
    use WindowFrameExclusion::NoOthers;
    let source: ArrayRef = Arc::new(StringArray::from(vec!["unused", "z", "z", "a", "a", "z"]));
    let texts = source.slice(1, 5);
    for (name, positions) in [("min", [0, 0, 2, 2, 3]), ("max", [0, 0, 1, 1, 4])] {
        let kernel = tracked_window(name, &[EvaluatedArgument::Column(&texts)], &[], true);
        let host = Arc::new(TrackedHost::default());
        let view = Segments::new(std::slice::from_ref(&texts), &[], 2);
        let mut cursor = start(kernel, WindowClass::Partition, &host);
        for (i, expected) in positions.into_iter().enumerate() {
            let row = frame(i, [0, 0, 1, 1, 3][i], i + 1, NoOthers);
            let WindowRowResult::Source { position, .. } =
                step(cursor.as_mut(), &view, row).unwrap()
            else {
                panic!("missing text winner")
            };
            assert_eq!(position, expected);
        }
        drop(cursor);
        assert_eq!(host.live(), 0);
    }
}

#[test]
fn suffix_and_current_row_exclusion_have_linear_updates_across_segments() {
    use WindowFrameExclusion::*;
    let n = 33;
    let input = int64s(&vec![Some(1); n]);
    for width in [1, 7, n] {
        for exclusion in [NoOthers, CurrentRow] {
            for name in ["sum", "count"] {
                let host = Arc::new(TrackedHost::default());
                let kernel =
                    Fixture::new(name, nullable(&input), DecimalOverflowPolicy::ReportError)
                        .try_window(
                            Some(excluding(exclusion, WindowBound::UnboundedFollowing)),
                            false,
                            false,
                            &CompileControl::default(),
                        )
                        .unwrap();
                let mut cursor = start(kernel, WindowClass::Partition, &host);
                let view = Segments::new(std::slice::from_ref(&input), &[], width);
                take_work();
                for position in 0..n {
                    let lower = if exclusion == CurrentRow { 0 } else { position };
                    let expected = n - lower - usize::from(exclusion == CurrentRow);
                    let row = frame(position, lower, n, exclusion);
                    for _ in 0..2 {
                        let value = step(cursor.as_mut(), &view, row).unwrap();
                        assert_eq!(i64_value(value), Some(expected as i64));
                    }
                }
                if name == "count" {
                    assert_eq!(view.reads.get(), n);
                } else {
                    let (reads, additions, removals) = take_work();
                    assert_eq!(reads, additions + removals);
                    assert_eq!(view.reads.get(), reads);
                    assert!(
                        reads
                            <= if exclusion == CurrentRow {
                                3 * n
                            } else {
                                2 * n
                            }
                    );
                }
                drop(cursor);
                assert_eq!(host.live(), 0);
            }
        }
    }
}

#[test]
fn distinct_excludes_before_checked_addition_but_plain_sum_removes_after_it() {
    use WindowFrameExclusion::*;
    let input = int64s(&[Some(i64::MAX), Some(1)]);
    let host = Arc::new(TrackedHost::default());
    let fixture = Fixture::new("sum", nullable(&input), DecimalOverflowPolicy::ReportError);
    let view = Segments::new(&[input], &[], 1);
    for distinct in [false, true] {
        let kernel = fixture
            .try_window(
                Some(excluding(CurrentRow, WindowBound::UnboundedFollowing)),
                false,
                distinct,
                &CompileControl::default(),
            )
            .unwrap();
        let mut cursor = start(kernel, WindowClass::Partition, &host);
        let first = step(cursor.as_mut(), &view, frame(0, 0, 2, CurrentRow));
        if distinct {
            assert_eq!(i64_value(first.unwrap()), Some(1));
            assert_eq!(
                i64_value(step(cursor.as_mut(), &view, frame(1, 0, 2, CurrentRow)).unwrap()),
                Some(i64::MAX)
            );
        } else {
            assert!(
                first
                    .unwrap_err()
                    .to_string()
                    .contains("sum result overflows BIGINT")
            );
        }
    }
    assert_eq!(host.live(), 0);
}

#[test]
fn numeric_distinct_replaces_departed_keys_and_extends_both_edges_once() {
    use WindowFrameExclusion::NoOthers;
    let host = Arc::new(TrackedHost::default());
    for (input, starts, expected) in [
        (
            vec![Some(1), Some(1), Some(3), None, Some(3), Some(1)],
            vec![0, 0, 0, 1, 2, 3],
            vec![1, 1, 4, 4, 3, 4],
        ),
        (
            vec![Some(1), Some(i64::MAX), Some(-1), None],
            vec![0, 1, 1, 0],
            vec![1, i64::MAX, i64::MAX - 1, i64::MAX],
        ),
    ] {
        let values = int64s(&input);
        let kernel = Fixture::new("sum", nullable(&values), DecimalOverflowPolicy::ReportError)
            .try_window(None, false, true, &CompileControl::default())
            .unwrap();
        let view = Segments::new(&[values], &[], 1);
        let mut cursor = start(kernel, WindowClass::Partition, &host);
        for (i, first) in starts.into_iter().enumerate() {
            let row = frame(i, first, i + 1, NoOthers);
            for _ in 0..2 {
                assert_eq!(
                    i64_value(step(cursor.as_mut(), &view, row).unwrap()),
                    Some(expected[i])
                );
            }
        }
    }
    assert_eq!(host.live(), 0);
}

#[test]
fn numeric_distinct_resumes_without_replaying_a_prefix_and_releases_on_failure() {
    use WindowFrameExclusion::NoOthers;
    use std::sync::atomic::Ordering::SeqCst;
    let n = 512;
    let data = int64s(&(0..n as i64).map(Some).collect::<Vec<_>>());
    for name in ["sum", "avg"] {
        let host = Arc::new(TrackedHost::default());
        let view = Segments::new(std::slice::from_ref(&data), &[], 3);
        let kernel = Fixture::new(name, nullable(&data), DecimalOverflowPolicy::ReportError)
            .try_window(None, false, true, &CompileControl::default())
            .unwrap();
        let mut cursor = start(kernel.clone(), WindowClass::Partition, &host);
        let initial = host.live();
        for i in 0..n - 1 {
            step(cursor.as_mut(), &view, frame(i, 0, i + 1, NoOthers)).unwrap();
        }
        // One key lookup and one numeric contribution per unique value.
        assert_eq!(view.reads.get(), 2 * (n - 1));
        assert!(host.live() > initial);
        let rebuild = frame(n - 1, 1, n, NoOthers);
        let mut no_more = |_| 0;
        assert!(matches!(
            cursor
                .advance(
                    &view,
                    rebuild,
                    &mut WindowWork::new(&mut no_more),
                    &Control::default()
                )
                .unwrap(),
            WindowProgress::Pending
        ));
        let control = Control {
            refusal: Some((1, KernelFailure::Cancelled)),
            ..Default::default()
        };
        assert_eq!(
            controlled_step(cursor.as_mut(), &view, rebuild, &control).unwrap_err(),
            WindowEvaluationFailure::Kernel(KernelFailure::Cancelled)
        );
        drop(cursor);
        assert_eq!(host.live(), 0);

        let mut cursor = start(kernel.clone(), WindowClass::Partition, &host);
        host.refuse.store(true, SeqCst);
        assert_eq!(
            step(cursor.as_mut(), &view, frame(0, 0, n, NoOthers)).unwrap_err(),
            WindowEvaluationFailure::Kernel(KernelFailure::ResourceExhausted)
        );
        drop(cursor);
        assert_eq!(host.live(), 0);
        host.refuse.store(false, SeqCst);
        let mut cursor = start(kernel, WindowClass::Partition, &host);
        step(cursor.as_mut(), &view, frame(0, 0, n, NoOthers)).unwrap();
        view.reads.set(0);
        step(cursor.as_mut(), &view, frame(1, 1, n, NoOthers)).unwrap();
        assert_eq!(view.reads.get(), 2 * (n - 1));
        drop(cursor);
        assert_eq!(host.live(), 0);
    }
}

#[test]
fn floating_updates_depend_on_frame_overlap_and_distinct() {
    use WindowFrameExclusion::NoOthers;
    let host = Arc::new(TrackedHost::default());
    for (name, distinct, last) in [
        ("sum", false, 2.0),
        ("sum", true, 3.0),
        ("avg", false, 2.0 / 3.0),
        ("avg", true, 1.0),
    ] {
        let values: ArrayRef = Arc::new(Float64Array::from(vec![1e16, 1.0, 0.0, 2.0]));
        let kernel = Fixture::new(name, nullable(&values), DecimalOverflowPolicy::ReportError)
            .try_window(None, false, distinct, &CompileControl::default())
            .unwrap();
        let view = Segments::new(&[values], &[], 1);
        let mut cursor = start(kernel, WindowClass::Partition, &host);
        for i in 0usize..4 {
            let row = frame(i, i.saturating_sub(2), i + 1, NoOthers);
            let WindowRowResult::Value(result) = step(cursor.as_mut(), &view, row).unwrap() else {
                panic!("expected floating result")
            };
            if i == 3 {
                assert_eq!(
                    result
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap()
                        .value(0),
                    last,
                    "{name} distinct={distinct}"
                );
            }
        }
    }
    assert_eq!(host.live(), 0);
}

#[test]
fn segmented_sliding_count_and_distinct_fold_retire_departed_values() {
    use WindowFrameExclusion::*;
    let input = int64s(&[Some(2), Some(2), None, None, Some(3), Some(4), Some(2)]);
    let host = Arc::new(TrackedHost::default());
    for (name, expected) in [
        (
            "count",
            [
                Some(1),
                Some(2),
                Some(1),
                Some(0),
                Some(1),
                Some(2),
                Some(2),
            ],
        ),
        (
            "sum",
            [Some(2), Some(4), Some(2), None, Some(3), Some(7), Some(6)],
        ),
        (
            "bitwise_xor_agg",
            [Some(2), Some(2), Some(2), None, Some(3), Some(7), Some(6)],
        ),
    ] {
        let mut spec = excluding(NoOthers, WindowBound::CurrentRow);
        spec.start = WindowBound::Preceding(());
        let kernel = Fixture::new(name, nullable(&input), DecimalOverflowPolicy::ReportError)
            .try_window(
                Some(spec),
                false,
                name == "bitwise_xor_agg",
                &CompileControl::default(),
            )
            .unwrap();
        let mut cursor = start(kernel, WindowClass::Row { following: 0 }, &host);
        let view = Segments::new(std::slice::from_ref(&input), &[], 2);
        for (i, value) in expected.into_iter().enumerate() {
            let row = frame(i, i.saturating_sub(1), i + 1, NoOthers);
            assert_eq!(i64_value(step(cursor.as_mut(), &view, row).unwrap()), value);
        }
        if name == "count" {
            assert_eq!(view.reads.get(), view.rows);
        }
        drop(cursor);
        assert_eq!(host.live(), 0);
    }
}

#[test]
fn by_winner_uses_stable_positions_and_only_updates_new_rows() {
    use WindowFrameExclusion::*;
    let values = int64s(&[Some(4), Some(5), None, Some(6), Some(7), Some(8)]);
    let keys = int64s(&[Some(2), Some(2), Some(3), None, Some(1), Some(5)]);
    let kernel = tracked_window(
        "max_by",
        &[
            EvaluatedArgument::Column(&values),
            EvaluatedArgument::Column(&keys),
        ],
        &[],
        false,
    );
    let host = Arc::new(TrackedHost::default());
    let mut cursor = start(kernel, WindowClass::Partition, &host);
    let view = Segments::new(&[values, keys], &[], 2);
    for (i, (lower, end, winner, updates)) in [
        (0, 2, Some(0), 2),
        (0, 2, Some(0), 0),
        (0, 3, Some(2), 1),
        (3, 4, None, 1),
        (3, 5, Some(4), 1),
        (3, 6, Some(5), 1),
    ]
    .into_iter()
    .enumerate()
    {
        let row = frame(i, lower, end, NoOthers);
        let before = view.reads.get();
        for _ in 0..2 {
            let position = match step(cursor.as_mut(), &view, row).unwrap() {
                WindowRowResult::Source {
                    channel: WindowArgument::Logical(0),
                    position,
                } => Some(position),
                WindowRowResult::Null => None,
                value => panic!("unexpected BY result {value:?}"),
            };
            assert_eq!(position, winner);
        }
        assert_eq!(view.reads.get() - before, 2 * updates);
    }
    let control = Control {
        refusal: Some((1, KernelFailure::ResourceExhausted)),
        ..Default::default()
    };
    let row = frame(5, 3, 6, NoOthers);
    let mut all = |n| n;
    let mut visits = WindowWork::new(&mut all);
    let failure = cursor
        .advance(&view, row, &mut visits, &control)
        .unwrap_err();
    assert_eq!(step(cursor.as_mut(), &view, row).unwrap_err(), failure);
    drop(cursor);
    assert_eq!(host.live(), 0);
}

#[test]
fn ordered_arrays_resume_odd_merge_passes_and_charge_each_duplicate() {
    use WindowFrameExclusion::NoOthers;
    use arrow_array::ListArray;
    let n = 512usize;
    let values: ArrayRef = Arc::new(Int64Array::from_iter_values(0..n as i64));
    let keys: ArrayRef = Arc::new(Int64Array::from_iter_values(
        (0..n as i64).map(|i| -(i / 3)),
    ));
    let host = Arc::new(TrackedHost::default());
    for distinct in [false, true] {
        let source = if distinct {
            keys.clone()
        } else {
            values.clone()
        };
        let kernel = tracked_window(
            "array_agg",
            &[EvaluatedArgument::Column(&source)],
            &[EvaluatedArgument::Column(&keys)],
            distinct,
        );
        let mut cursor = start(kernel, WindowClass::Partition, &host);
        let view = Segments::new(&[source], std::slice::from_ref(&keys), 17);
        let row = frame(0, 0, n, NoOthers);
        let control = Control::default();
        let mut paid = 0;
        let value = loop {
            let mut budget = 31;
            let mut take = |n: usize| {
                let got = n.min(budget);
                budget -= got;
                paid += got;
                got
            };
            match cursor
                .advance(&view, row, &mut WindowWork::new(&mut take), &control)
                .unwrap()
            {
                WindowProgress::Pending => assert_eq!(budget, 0),
                WindowProgress::Complete(WindowRowResult::Value(value)) => break value,
                _ => panic!("expected list"),
            }
        };
        let expected = if distinct {
            (0..n.div_ceil(3) as i64)
                .map(|i| -i)
                .rev()
                .collect::<Vec<_>>()
        } else {
            let mut positions = (0..n as i64).collect::<Vec<_>>();
            positions.sort_by_key(|i| -(i / 3));
            positions
        };
        let unique = expected.len();
        let passes = unique.next_power_of_two().ilog2() as usize;
        // Scan, temporary initialization, merge writes, copy-back and updates.
        assert_eq!(paid, n + unique * (2 + passes + passes % 2));
        let arrays = value.as_any().downcast_ref::<ListArray>().unwrap();
        let elements = arrays.value(0);
        assert_eq!(
            elements
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .as_ref(),
            expected
        );
        let before = view.reads.get();
        let WindowRowResult::Value(repeated) =
            step(cursor.as_mut(), &view, frame(1, 0, n, NoOthers)).unwrap()
        else {
            panic!("expected peer result")
        };
        assert!(Arc::ptr_eq(&value, &repeated));
        assert_eq!(view.reads.get(), before);
        drop(cursor);
        drop(repeated);
        drop(elements);
        drop(value);
        assert_eq!(host.live(), 0);
    }
}

#[test]
fn listagg_sorted_prefix_inserts_before_old_rows_and_preserves_truncation() {
    use WindowFrameExclusion::NoOthers;
    let host = Arc::new(TrackedHost::default());
    let columns: [ArrayRef; 5] = [
        Arc::new(StringArray::from(vec![
            "z".to_string(),
            "a".to_string(),
            "b".repeat(1_048_576),
            "c".to_string(),
        ])),
        Arc::new(StringArray::from(vec!["|"; 4])),
        Arc::new(BooleanArray::from(vec![false; 4])),
        Arc::new(StringArray::from(vec!["…"; 4])),
        Arc::new(BooleanArray::from(vec![true; 4])),
    ];
    let keys = int64s(&[Some(2), Some(1), Some(3), Some(4)]);
    let kernel = tracked_window(
        "listagg",
        &columns.each_ref().map(EvaluatedArgument::Column),
        &[EvaluatedArgument::Column(&keys)],
        false,
    );
    let mut cursor = start(kernel, WindowClass::Partition, &host);
    let view = Segments::new(&columns, &[keys], 2);
    for (i, expected) in ["z", "a|z", "a|z|…(1)", "a|z|…(2)"].into_iter().enumerate() {
        let WindowRowResult::Value(result) =
            step(cursor.as_mut(), &view, frame(i, 0, i + 1, NoOthers)).unwrap()
        else {
            panic!("missing LISTAGG result")
        };
        assert_eq!(
            result
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            expected
        );
    }
    drop(cursor);
    assert_eq!(host.live(), 0);
}

#[test]
fn segmented_prefix_folds_keep_the_same_bytes_and_only_read_new_positions() {
    use WindowFrameExclusion::NoOthers;
    let host = Arc::new(TrackedHost::default());
    let input = int64s(&[Some(2), Some(3), Some(2), None, Some(4), Some(6)]);
    for (name, distinct) in [
        ("bitwise_xor_agg", false),
        ("bitwise_xor_agg", true),
        ("checksum", false),
        ("skewness", false),
        ("histogram", false),
    ] {
        let kernel = tracked_window(name, &[EvaluatedArgument::Column(&input)], &[], distinct);
        let mut expected = Vec::new();
        for width in [6, 1, 4] {
            let mut cursor = start(kernel.clone(), WindowClass::Partition, &host);
            let view = Segments::new(std::slice::from_ref(&input), &[], width);
            for (i, end) in [1, 2, 3, 3, 5, 6].into_iter().enumerate() {
                let WindowRowResult::Value(value) =
                    step(cursor.as_mut(), &view, frame(i, 0, end, NoOthers)).unwrap()
                else {
                    panic!("missing {name} result")
                };
                if width == 6 {
                    expected.push(value);
                } else {
                    assert_eq!(value.to_data(), expected[i].to_data(), "{name}, row {i}");
                }
                assert_eq!(view.reads.get(), end, "{name}, row {i}");
            }
        }
        drop(expected);
        assert_eq!(host.live(), 0);
    }
}

#[test]
fn prefix_extrema_and_by_retain_the_first_cross_segment_tie() {
    use WindowFrameExclusion::NoOthers;
    let host = Arc::new(TrackedHost::default());
    let values: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "c", "d"]));
    let keys = int64s(&[Some(1), Some(3), Some(3), Some(4)]);
    let kernel = tracked_window(
        "max_by",
        &[
            EvaluatedArgument::Column(&values),
            EvaluatedArgument::Column(&keys),
        ],
        &[],
        false,
    );
    for (whole, expected) in [(true, [3, 3, 3, 3]), (false, [0, 1, 1, 3])] {
        let view = Segments::new(&[values.clone(), keys.clone()], &[], 2);
        let mut cursor = start(kernel.clone(), WindowClass::Partition, &host);
        for (i, expected) in expected.into_iter().enumerate() {
            let row = frame(i, 0, if whole { 4 } else { i + 1 }, NoOthers);
            let WindowRowResult::Source { position, .. } =
                step(cursor.as_mut(), &view, row).unwrap()
            else {
                panic!("missing BY source")
            };
            assert_eq!(position, expected);
        }
        assert_eq!(view.reads.get(), 8);
    }
    let texts: ArrayRef = Arc::new(StringArray::from(vec!["a", "z", "z", "b"]));
    let kernel = tracked_window("max", &[EvaluatedArgument::Column(&texts)], &[], false);
    let view = Segments::new(&[texts], &[], 2);
    let mut cursor = start(kernel, WindowClass::Row { following: 0 }, &host);
    for (i, expected) in [0, 1, 1, 1].into_iter().enumerate() {
        let WindowRowResult::Source { position, .. } =
            step(cursor.as_mut(), &view, frame(i, 0, i + 1, NoOthers)).unwrap()
        else {
            panic!("missing VARCHAR source")
        };
        assert_eq!(position, expected);
        let history = cursor.history(WindowArgument::Logical(0));
        assert_eq!(history.selected, Some(expected));
        assert_eq!(history.from, Some(i + 1));
    }
    drop(cursor);
    assert_eq!(host.live(), 0);
}

#[test]
fn segmented_suffix_exclusion_and_sliding_visit_bounds_at_work_page_scale() {
    use WindowFrameExclusion::*;
    let host = Arc::new(TrackedHost::default());
    for n in [4096usize, 8192] {
        for (width, with_nulls) in [(n, false), (1, false), (127, true)] {
            let non_null = |end: usize| {
                if with_nulls {
                    end - end.div_ceil(3)
                } else {
                    end
                }
            };
            let data = int64s(
                &(0..n)
                    .map(|i| (!with_nulls || i % 3 != 0).then_some(1))
                    .collect::<Vec<_>>(),
            );
            let view = Segments::new(std::slice::from_ref(&data), &[], width);
            for (sliding, exclusion) in [(false, NoOthers), (false, CurrentRow), (true, NoOthers)] {
                let class = if sliding {
                    WindowClass::Row { following: 0 }
                } else {
                    WindowClass::Partition
                };
                let mut spec = excluding(exclusion, WindowBound::UnboundedFollowing);
                if sliding {
                    spec.start = WindowBound::Preceding(());
                    spec.end = WindowBound::CurrentRow;
                } else if exclusion == NoOthers {
                    spec.start = WindowBound::CurrentRow;
                }
                let prepare = |name, inputs: &[EvaluatedArgument<'_>]| {
                    tracked_window_with_options(name, inputs, &[], false, None, Some(spec))
                };
                let args = [EvaluatedArgument::Column(&data)];
                let mut sum = start(prepare("sum", &args), class, &host);
                let mut count = start(prepare("count", &args), class, &host);
                let mut star = start(prepare("count", &[]), class, &host);
                view.reads.set(0);
                take_work();
                for i in 0..n {
                    let (lower, end) = if sliding {
                        (i.saturating_sub(999), i + 1)
                    } else if exclusion == CurrentRow {
                        (0, n)
                    } else {
                        (i, n)
                    };
                    let row = frame(i, lower, end, exclusion);
                    let length = end - lower - usize::from(exclusion == CurrentRow);
                    let nn = non_null(end)
                        - non_null(lower)
                        - usize::from(exclusion == CurrentRow && (!with_nulls || i % 3 != 0));
                    let before = view.reads.get();
                    assert_eq!(
                        i64_value(step(star.as_mut(), &view, row).unwrap()),
                        Some(length as i64)
                    );
                    assert_eq!(view.reads.get(), before);
                    assert_eq!(
                        i64_value(step(count.as_mut(), &view, row).unwrap()),
                        Some(nn as i64)
                    );
                    assert_eq!(
                        i64_value(step(sum.as_mut(), &view, row).unwrap()),
                        (nn != 0).then_some(nn as i64)
                    );
                }
                let (reads, additions, removals) = take_work();
                assert_eq!(view.reads.get(), n + reads);
                assert!(
                    reads
                        <= if exclusion == CurrentRow {
                            3 * n - 1
                        } else {
                            2 * n
                        }
                );
                let expected = if sliding {
                    (non_null(n), non_null(n - 1000))
                } else if exclusion == CurrentRow {
                    // SUM builds the raw frame, then removes each excluded row.
                    (non_null(n) + non_null(n - 1), non_null(n))
                } else {
                    // The last suffix rebuilds when one row stays and one leaves.
                    (non_null(n) + non_null(n) - non_null(n - 1), non_null(n - 2))
                };
                assert_eq!((additions, removals), expected);
                if !with_nulls {
                    assert_eq!(reads, additions + removals);
                }
                drop((sum, count, star));
                assert_eq!(host.live(), 0);
            }
        }
    }
}

#[test]
fn ties_group_and_fully_excluded_peers_restore_the_raw_sum() {
    use WindowFrameExclusion::*;
    let input = int64s(&[Some(2), Some(3), Some(5)]);
    let host = Arc::new(TrackedHost::default());
    let view = Segments::new(std::slice::from_ref(&input), &[], 1);
    for (exclusion, expected) in [(Group, [5, 5, 5]), (Ties, [7, 8, 10])] {
        let kernel = tracked_window_with_options(
            "sum",
            &[EvaluatedArgument::Column(&input)],
            &[],
            false,
            None,
            Some(excluding(exclusion, WindowBound::UnboundedFollowing)),
        );
        let mut cursor = start(kernel, WindowClass::Partition, &host);
        let raw = WindowRowRange { start: 0, end: 3 };
        for (position, value) in expected.into_iter().enumerate() {
            let peer = if position < 2 {
                WindowRowRange { start: 0, end: 2 }
            } else {
                WindowRowRange { start: 2, end: 3 }
            };
            let row = WindowRow {
                position,
                peer,
                peer_ordinal: usize::from(position == 2),
                frame: WindowFrameRows::resolve(raw, peer, position, exclusion),
            };
            assert_eq!(
                i64_value(step(cursor.as_mut(), &view, row).unwrap()),
                Some(value)
            );
        }
    }
    let kernel = tracked_window_with_options(
        "sum",
        &[EvaluatedArgument::Column(&input)],
        &[],
        false,
        None,
        Some(excluding(Group, WindowBound::UnboundedFollowing)),
    );
    let mut cursor = start(kernel, WindowClass::Partition, &host);
    let peer = WindowRowRange { start: 0, end: 3 };
    take_work();
    for position in 0..3 {
        let row = WindowRow {
            position,
            peer,
            peer_ordinal: 0,
            frame: WindowFrameRows::resolve(peer, peer, position, Group),
        };
        assert_eq!(i64_value(step(cursor.as_mut(), &view, row).unwrap()), None);
    }
    // Each peer restores all three values before applying EXCLUDE GROUP.
    assert_eq!(take_work(), (18, 9, 9));
    drop(cursor);
    assert_eq!(host.live(), 0);
}

#[test]
fn by_ties_never_reuse_a_previous_exclusion_or_partition() {
    let values = int64s(&[Some(3), Some(1), Some(9), Some(5)]);
    let kernel = tracked_window_with_options(
        "max_by",
        &[EvaluatedArgument::Column(&values); 2],
        &[],
        false,
        None,
        Some(excluding(
            WindowFrameExclusion::Ties,
            WindowBound::UnboundedFollowing,
        )),
    );
    let host = Arc::new(TrackedHost::default());
    let peer = WindowRowRange { start: 0, end: 2 };
    for partition in 0..2 {
        let view = Segments::new(
            &[
                values.slice(2 * partition, 2),
                values.slice(2 * partition, 2),
            ],
            &[],
            1,
        );
        let mut cursor = start_checked(
            kernel.clone(),
            WindowInvocationContext::partition(0, partition),
            WindowClass::Partition,
            host.clone(),
            &Control::default(),
        )
        .unwrap();
        for position in 0..2 {
            let row = WindowRow {
                position,
                peer,
                peer_ordinal: 0,
                frame: WindowFrameRows::resolve(peer, peer, position, WindowFrameExclusion::Ties),
            };
            let WindowRowResult::Source {
                position: winning, ..
            } = step(cursor.as_mut(), &view, row).unwrap()
            else {
                panic!("missing winner")
            };
            assert_eq!(winning, position);
        }
        drop(cursor);
        assert_eq!(host.live(), 0);
    }
}

#[test]
fn segmented_exact_domains_exclude_in_their_original_type_and_preserve_zero() {
    use WindowFrameExclusion::CurrentRow;
    let boolean: ArrayRef = Arc::new(BooleanArray::from(vec![None, Some(false)]));
    let integer: ArrayRef = Arc::new(Int32Array::from(vec![None, Some(0)]));
    let decimal = decimals(&[None, Some(0)], 38, 2);
    let host = Arc::new(TrackedHost::default());
    for (ty, input) in [
        (nullable(&boolean), boolean),
        (nullable(&integer), integer),
        (nullable(&decimal), decimal),
        (largeint_type(), largeints(&[None, Some(0)])),
    ] {
        let fixture = Fixture::new("sum", ty, DecimalOverflowPolicy::ReportError);
        let kernel = fixture
            .try_window(
                Some(excluding(CurrentRow, WindowBound::UnboundedFollowing)),
                false,
                false,
                &CompileControl::default(),
            )
            .unwrap();
        let reference = fixture.aggregate();
        let view = Segments::new(std::slice::from_ref(&input), &[], 1);
        let mut cursor = start(kernel, WindowClass::Partition, &host);
        for i in 0..2 {
            let WindowRowResult::Value(result) =
                step(cursor.as_mut(), &view, frame(i, 0, 2, CurrentRow)).unwrap()
            else {
                panic!("missing SUM value")
            };
            let expected = oracle(
                &reference,
                &input,
                WindowRowRange {
                    start: 1 - i,
                    end: 2 - i,
                },
            )
            .unwrap();
            assert_eq!(result.to_data(), expected.to_data());
            assert_eq!(result.is_null(0), i == 1);
        }
        drop(cursor);
        assert_eq!(host.live(), 0);
    }
}

#[test]
fn bigint_rebuilds_short_overlaps_and_checks_each_removal_for_long_ones() {
    use WindowFrameExclusion::NoOthers;
    let host = Arc::new(TrackedHost::default());
    let input = int64s(&[Some(-1), Some(1), Some(i64::MAX)]);
    let kernel = Fixture::new("sum", nullable(&input), DecimalOverflowPolicy::ReportError).window();
    let view = Segments::new(&[input], &[], 1);
    let mut cursor = start(kernel, WindowClass::Partition, &host);
    for (i, begin) in [0, 0, 2].into_iter().enumerate() {
        let value = step(cursor.as_mut(), &view, frame(i, begin, 3, NoOthers)).unwrap();
        assert_eq!(i64_value(value), Some(i64::MAX));
    }
    drop(cursor);
    let input = int64s(&[Some(-1), Some(1), Some(i64::MAX), Some(0), Some(0)]);
    let kernel = Fixture::new("sum", nullable(&input), DecimalOverflowPolicy::ReportError).window();
    let view = Segments::new(&[input], &[], 1);
    let mut cursor = start(kernel, WindowClass::Partition, &host);
    take_work();
    let first = step(cursor.as_mut(), &view, frame(0, 0, 5, NoOthers)).unwrap();
    assert_eq!(i64_value(first), Some(i64::MAX));
    // The overlap is three rows. Removing -1 overflows before +1 leaves.
    let error = step(cursor.as_mut(), &view, frame(2, 2, 5, NoOthers)).unwrap_err();
    assert!(error.to_string().contains("sum result overflows BIGINT"));
    drop(cursor);
    assert_eq!(host.live(), 0);
}

#[test]
fn segmented_double_suffix_rebuilds_without_an_inverse_update() {
    use WindowFrameExclusion::NoOthers;
    let host = Arc::new(TrackedHost::default());
    let input: ArrayRef = Arc::new(Float64Array::from(vec![1e16, 1.0]));
    let kernel = Fixture::new("sum", nullable(&input), DecimalOverflowPolicy::ReportError).window();
    let view = Segments::new(&[input], &[], 1);
    let mut cursor = start(kernel, WindowClass::Partition, &host);
    for (i, expected) in [1e16, 1.0].into_iter().enumerate() {
        let WindowRowResult::Value(value) =
            step(cursor.as_mut(), &view, frame(i, i, 2, NoOthers)).unwrap()
        else {
            panic!("missing DOUBLE SUM")
        };
        assert_eq!(
            value
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0),
            expected
        );
    }
    assert_eq!(view.reads.get(), 3);
    drop(cursor);
    assert_eq!(host.live(), 0);
}

#[test]
fn segmented_binary_sketches_build_distinct_and_merge_once_per_added_row() {
    use crate::aggregate_fold_tests::prepare;
    use WindowFrameExclusion::NoOthers;
    let host = Arc::new(TrackedHost::default());
    for (name, source) in [
        ("approx_set", int64s(&[Some(3), Some(3), Some(9)])),
        (
            "tdigest_agg",
            Arc::new(Float64Array::from(vec![3.0, 3.0, 9.0])) as ArrayRef,
        ),
    ] {
        let PreparedPureKernel::Window(build) = prepare(name, &[nullable(&source)], true, true)
        else {
            panic!("missing sketch build")
        };
        let digest = build.contract().result_type().clone();
        let PreparedPureKernel::Window(merge) = prepare("merge", &[digest], false, true) else {
            panic!("missing sketch merge")
        };
        let mut expected = Vec::new();
        for width in [3, 1] {
            let view = Segments::new(std::slice::from_ref(&source), &[], width);
            let mut cursor = start(build.clone(), WindowClass::Partition, &host);
            let mut snapshots = Vec::new();
            for i in 0..3 {
                let row = frame(i, 0, i + 1, NoOthers);
                let WindowRowResult::Value(value) = step(cursor.as_mut(), &view, row).unwrap()
                else {
                    panic!("missing sketch")
                };
                if i == 1 {
                    let prev: &ArrayRef = &snapshots[0];
                    assert_eq!(prev.to_data(), value.to_data());
                }
                snapshots.push(value);
            }
            drop(cursor);
            let blobs = arrow_select::concat::concat(
                &snapshots
                    .iter()
                    .map(|array| array.as_ref())
                    .collect::<Vec<_>>(),
            )
            .unwrap();
            let view = Segments::new(&[blobs], &[], width);
            let mut cursor = start(merge.clone(), WindowClass::Partition, &host);
            for (i, end) in [1, 3, 3].into_iter().enumerate() {
                let WindowRowResult::Value(value) =
                    step(cursor.as_mut(), &view, frame(i, 0, end, NoOthers)).unwrap()
                else {
                    panic!("missing merged sketch")
                };
                assert_eq!(view.reads.get(), end);
                if width == 3 {
                    expected.push(value);
                } else {
                    assert_eq!(value.to_data(), expected[i].to_data());
                }
            }
        }
        drop(expected);
        assert_eq!(host.live(), 0);
    }
}

/// A rebuilt frame starts from its own first valid row, which also supplies
/// the limit. Earlier answers outlive the frame, the cursor and the host.
#[test]
fn first_value_and_top_n_restart_with_each_frame_and_release_its_state() {
    use WindowFrameExclusion::{CurrentRow, NoOthers};
    use arrow_array::ListArray;
    let input = [None, Some(7), Some(8), Some(9), Some(5), Some(6)];
    let source = int64s(&input);
    let wide = largeints(&input.map(|value| value.map(i128::from)));
    // The first row has no value, so its invalid limit is never read.
    let limits = int64s(&[Some(0), Some(1), Some(3), Some(2), Some(1), Some(1)]);
    let frames = [
        (0, 1, NoOthers),
        (0, 2, NoOthers),
        (1, 3, NoOthers),
        (2, 4, NoOthers),
        (3, 5, CurrentRow),
        (5, 5, NoOthers),
    ];
    // The batch adapter receives the last exclusion as an ordinary bound.
    let batched = ranges(&[(0, 1), (0, 2), (1, 3), (2, 4), (3, 4), (5, 5)]);
    let host = Arc::new(TrackedHost::default());
    let run = |kernel: Arc<dyn PreparedWindowKernel>, columns: &[ArrayRef]| {
        let mut runs = Vec::new();
        for width in [6, 2] {
            let view = Segments::new(columns, &[], width);
            let mut cursor = start(kernel.clone(), WindowClass::Partition, &host);
            let mut answers = Vec::new();
            for (i, (from, to, exclusion)) in frames.into_iter().enumerate() {
                let WindowRowResult::Value(answer) =
                    step(cursor.as_mut(), &view, frame(i, from, to, exclusion)).unwrap()
                else {
                    panic!("missing frame answer")
                };
                answers.push(answer);
            }
            drop(cursor);
            assert_eq!(host.live(), 0);
            runs.push(answers);
        }
        let logical = columns
            .iter()
            .map(EvaluatedArgument::Column)
            .collect::<Vec<_>>();
        let control = Control::default();
        let mut partition =
            begin_tracked(kernel.clone(), &logical, &[], &batched, host.clone()).unwrap();
        let output = partition
            .evaluate(Selection::all(6), 6, &control)
            .inspect(|out| assert_window(kernel.contract(), out))
            .unwrap();
        runs.push((0..6).map(|row| output.values().slice(row, 1)).collect());
        partition.finish(&control).unwrap();
        drop(partition);
        drop(output);
        assert_eq!(host.live(), 0);
        runs
    };

    let first = [None, Some(7), Some(7), Some(8), Some(9), None];
    for name in ["any_value", "arbitrary"] {
        for distinct in [false, true] {
            let kernel = tracked_window(name, &[EvaluatedArgument::Column(&source)], &[], distinct);
            for answers in run(kernel, std::slice::from_ref(&source)) {
                for (answer, expected) in answers.iter().zip(first) {
                    assert_eq!(answer.to_data(), int64s(&[expected]).to_data(), "{name}");
                }
            }
        }
    }

    let smallest: [&[i64]; 6] = [&[], &[7], &[7], &[8, 9], &[9], &[]];
    let largest: [&[i64]; 6] = [&[], &[7], &[8], &[9, 8], &[9], &[]];
    for (name, expected) in [("min", smallest), ("max", largest)] {
        for (values, first_argument) in [(&source, None), (&wide, Some(largeint_type()))] {
            let logical = [
                EvaluatedArgument::Column(values),
                EvaluatedArgument::Column(&limits),
            ];
            let kernel = tracked_window_with_options(
                name,
                &logical,
                &[],
                false,
                first_argument.as_ref(),
                None,
            );
            for answers in run(kernel, &[values.clone(), limits.clone()]) {
                for (answer, expected) in answers.iter().zip(expected) {
                    let list = answer.as_any().downcast_ref::<ListArray>().unwrap();
                    assert_eq!(list.is_null(0), expected.is_empty(), "{name}");
                    if expected.is_empty() {
                        continue;
                    }
                    let expected = if first_argument.is_some() {
                        largeints(
                            &expected
                                .iter()
                                .map(|&value| Some(i128::from(value)))
                                .collect::<Vec<_>>(),
                        )
                    } else {
                        int64s(&expected.iter().copied().map(Some).collect::<Vec<_>>())
                    };
                    assert_eq!(list.value(0).to_data(), expected.to_data(), "{name}");
                }
            }
        }
    }
}

#[test]
fn an_invalid_top_n_limit_fails_only_when_a_frame_reads_it_first() {
    use WindowFrameExclusion::NoOthers;
    let source = int64s(&[Some(4), Some(3)]);
    let limits = int64s(&[Some(2), Some(0)]);
    let kernel = tracked_window(
        "min",
        &[
            EvaluatedArgument::Column(&source),
            EvaluatedArgument::Column(&limits),
        ],
        &[],
        false,
    );
    let host = Arc::new(TrackedHost::default());
    let view = Segments::new(&[source.clone(), limits.clone()], &[], 1);
    // The first valid row of the frame keeps deciding while the frame grows.
    let mut cursor = start(kernel.clone(), WindowClass::Partition, &host);
    for (i, end) in [1, 2].into_iter().enumerate() {
        step(cursor.as_mut(), &view, frame(i, 0, end, NoOthers)).unwrap();
    }
    drop(cursor);
    let mut cursor = start(kernel, WindowClass::Partition, &host);
    step(cursor.as_mut(), &view, frame(0, 0, 1, NoOthers)).unwrap();
    let WindowEvaluationFailure::Kernel(failure) =
        step(cursor.as_mut(), &view, frame(1, 1, 2, NoOthers)).unwrap_err()
    else {
        panic!("a limit failure belongs to the kernel")
    };
    assert_eq!(
        failure.to_string(),
        "min/max number of values must be between 1 and 10000, got 0"
    );
    drop(cursor);
    assert_eq!(host.live(), 0);
}

/// A live batch starts with the last row of the previous partition. When the
/// batch retires, the same logical positions have compact, zero-based origins.
struct LiveBatch {
    logical: Vec<ArrayRef>,
    order: Vec<ArrayRef>,
}
impl WindowInputView for LiveBatch {
    fn rows(&self) -> usize {
        3
    }
    fn source(&self, position: usize) -> Result<WindowSourceRow, KernelFailure> {
        Ok(WindowSourceRow {
            batch: 0,
            row: position + 1,
        })
    }
    fn segment(
        &self,
        channel: WindowArgument,
        _: usize,
    ) -> Result<WindowSegment<'_>, KernelFailure> {
        let array = match channel {
            WindowArgument::Logical(i) => &self.logical[i],
            WindowArgument::Order(i) => &self.order[i],
        };
        Ok(WindowSegment {
            rows: WindowRowRange { start: 0, end: 3 },
            argument: EvaluatedArgument::Column(array),
            ordinal: 0,
            batch_row: 1,
        })
    }
}

#[test]
fn collections_reborrow_compacted_history_after_a_partial_update() {
    use WindowFrameExclusion::NoOthers;
    use arrow_array::ListArray;
    let host = Arc::new(TrackedHost::default());
    for name in ["array_agg", "listagg"] {
        let live = if name == "array_agg" {
            LiveBatch {
                logical: vec![int64s(&[Some(99), Some(1), Some(2), Some(3)])],
                order: vec![],
            }
        } else {
            LiveBatch {
                logical: vec![
                    Arc::new(StringArray::from(vec!["old", "x", "y", "z"])),
                    Arc::new(StringArray::from(vec!["old", "|", "!", "?"])),
                    Arc::new(BooleanArray::from(vec![true; 4])),
                    Arc::new(StringArray::from(vec!["..."; 4])),
                    Arc::new(BooleanArray::from(vec![false; 4])),
                ],
                order: vec![int64s(&[Some(-1), Some(1), Some(2), Some(3)])],
            }
        };
        let channels =
            |values: &[ArrayRef]| values.iter().map(|a| a.slice(1, 3)).collect::<Vec<_>>();
        let compact = Segments::new(
            &channels(&live.logical),
            &channels(&live.order),
            if name == "array_agg" { 3 } else { 2 },
        );
        let kernel = tracked_window(
            name,
            &live
                .logical
                .iter()
                .map(EvaluatedArgument::Column)
                .collect::<Vec<_>>(),
            &live
                .order
                .iter()
                .map(EvaluatedArgument::Column)
                .collect::<Vec<_>>(),
            false,
        );
        let mut cursor = start(kernel, WindowClass::Partition, &host);
        let row = frame(0, 0, 3, NoOthers);
        // Three scan visits, three temporary slots, two merge passes and
        // the first ordered update. Unordered input prepays its first update.
        let mut grant = if name == "listagg" { 13 } else { 0 };
        let mut take = |wanted: usize| {
            let n = grant.min(wanted);
            grant -= n;
            n
        };
        let progress = cursor
            .advance(
                &live,
                row,
                &mut WindowWork::new(&mut take),
                &Control::default(),
            )
            .unwrap();
        assert!(matches!(progress, WindowProgress::Pending));
        let old = Arc::downgrade(&live.logical[0]);
        drop(live);
        assert!(
            old.upgrade().is_none(),
            "cursor kept the retired {name} input"
        );
        let WindowRowResult::Value(result) = step(cursor.as_mut(), &compact, row).unwrap() else {
            panic!("missing {name} result")
        };
        if name == "array_agg" {
            let items = result
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap()
                .value(0);
            assert_eq!(
                items
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .as_ref(),
                [1, 2, 3]
            );
        } else {
            assert_eq!(
                result
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .value(0),
                "x|y|z"
            );
        }
        drop(result);
        drop(cursor);
        assert_eq!(host.live(), 0);
    }
}
