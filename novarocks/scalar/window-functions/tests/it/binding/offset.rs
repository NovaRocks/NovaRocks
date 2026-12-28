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

use super::fixtures::*;
use arrow_array::{Array, ArrayRef, Int32Array, Int64Array, StringViewArray};
use novarocks_failure_types::FailureProjection;
use novarocks_function_types::kernel_failure::INVALID_FUNCTION_ARGUMENT;
use novarocks_functions::testkit::CountingAllocator;
use novarocks_functions::testkit::output_contract::{Stage, assert_values, assert_window};
use novarocks_functions::*;
use novarocks_scalar_types::WindowFrameExclusion::NoOthers;
use std::sync::Arc;

#[test]
fn repeated_wide_dynamic_lag_checks_only_the_selected_page() {
    let source = repeated_source();
    let offsets: ArrayRef = Arc::new(Int64Array::from_iter_values(0..ROWS as i64));
    let prepared = prepare("lag", &[column(&source), distance(true)], false);
    let arguments = [
        EvaluatedArgument::Column(&source),
        EvaluatedArgument::Column(&offsets),
    ];
    let peers = [WindowRowRange {
        start: 0,
        end: ROWS,
    }];
    let frames = vec![peers[0]; ROWS];
    check_repeated_source(
        prepared.clone(),
        geometry(&prepared, &arguments, &peers, &frames),
        &testkit::EvaluationRecorder::new(false, None),
    );
    let mut small = vec![""; ROWS];
    small[0] = "first";
    let small = utf8_rows(small);
    let arguments = [
        EvaluatedArgument::Column(&small),
        EvaluatedArgument::Column(&offsets),
    ];
    let control = testkit::EvaluationRecorder::new(false, None);
    let mut part = prepared
        .clone()
        .begin_partition(geometry(&prepared, &arguments, &peers, &frames), &control)
        .unwrap();
    let output = part
        .evaluate(Selection::all(ROWS), ROWS, &control)
        .inspect(|out| assert_window(prepared.contract(), out))
        .unwrap();
    let strings = utf8_values(output.values());
    assert_eq!(strings.len(), ROWS);
    assert!(strings.iter().all(|s| s == Some("first")));
}

#[test]
fn fixed_lead_can_select_the_last_segment_without_combining_its_aliases() {
    let text = "w".repeat(1 << 20);
    let view: ArrayRef = Arc::new(StringViewArray::from(vec!["", text.as_str()]));
    for source in [utf8_rows(vec!["", text.as_str()]), view] {
        check_last_segment(source, &text);
    }
}

fn check_last_segment(source: ArrayRef, text: &str) {
    let weak = Arc::downgrade(&source);
    let distance = ROWS as i64 - 1;
    let prepared = prepare("lead", &[column(&source), bigint(distance)], false);
    assert_eq!(prepared.access(), WindowAccess::Lead(distance as u64));
    let control = testkit::EvaluationRecorder::new(false, None);
    let mut cursor = prepared
        .clone()
        .start_stream(
            WindowInvocationContext::partition(0, 0),
            WindowClass::Row {
                following: distance as u64,
            },
            Arc::new(CountingAllocator::new(usize::MAX)),
            &control,
        )
        .unwrap();
    let input = Segments::new(vec![vec![source]; ROWS]);
    let WindowProgress::Complete(WindowRowResult::Source {
        channel: VALUE,
        position,
    }) = advance(
        cursor.as_mut(),
        &input,
        row(0, 0..ROWS, NoOthers),
        0,
        &control,
    )
    .unwrap()
    else {
        panic!("missing last segment")
    };
    assert_eq!(position, ROWS - 1);
    let (source, address) = input.value(VALUE, position).unwrap();
    assert_values(
        Stage::Window,
        prepared.contract().call().function_id(),
        &source.slice(address, 1),
        prepared.contract().result_type(),
    );
    let value = match source.as_any().downcast_ref::<StringViewArray>() {
        Some(views) => views.value(address),
        None => utf8_values(source).value(address),
    };
    assert_eq!(value, text);
    assert_eq!(input.rows() * value.len(), 1usize << 31);
    drop(input);
    assert!(weak.upgrade().is_none());
    assert_eq!(cursor.history(VALUE), WindowHistory::default());
}

#[test]
fn dynamic_offset_validation_stops_at_the_requested_row() {
    let source: ArrayRef = Arc::new(Int32Array::from(vec![99, 10, 11]));
    let control = testkit::EvaluationRecorder::new(false, None);
    for invalid in [None, Some(-1)] {
        let offsets: ArrayRef = Arc::new(Int64Array::from(vec![None, Some(0), invalid]));
        let input = Segments::new(vec![vec![source.clone(), offsets]]);
        let prepared = prepare("lag", &[column(&source), distance(true)], false);
        assert_eq!(prepared.access(), WindowAccess::Partition);
        let mut cursor = prepared
            .start_stream(
                WindowInvocationContext::partition(0, 0),
                WindowClass::Partition,
                Arc::new(CountingAllocator::new(usize::MAX)),
                &control,
            )
            .unwrap();
        assert!(matches!(
            advance(cursor.as_mut(), &input, row(0, 0..2, NoOthers), 0, &control).unwrap(),
            WindowProgress::Complete(WindowRowResult::Source {
                channel: VALUE,
                position: 0
            })
        ));
        assert_eq!(&*input.reads.borrow(), &[(OFFSET, 0)]);
        let Err(WindowEvaluationFailure::Kernel(error)) =
            advance(cursor.as_mut(), &input, row(1, 0..2, NoOthers), 0, &control)
        else {
            panic!("missing invalid offset at position 1")
        };
        assert_eq!(error.failure_fact().reason(), INVALID_FUNCTION_ARGUMENT);
    }
}

#[test]
fn fixed_lag_retains_only_the_observed_suffix_and_allocates_no_distance_table() {
    let source: ArrayRef = Arc::new(Int32Array::from(vec![99, 10, 11, 12]));
    let input = Segments::new(vec![vec![source.clone()]]);
    let control = testkit::EvaluationRecorder::new(false, None);
    let mut body = None;
    for distance in [None, Some(0), Some(2), Some(i64::MAX)] {
        let allocator = Arc::new(CountingAllocator::new(usize::MAX));
        let mut arguments = vec![column(&source)];
        if let Some(offset) = distance {
            arguments.push(bigint(offset));
        }
        let n = distance.unwrap_or(1) as usize;
        let prepared = prepare("lag", &arguments, false);
        assert_eq!(prepared.access(), WindowAccess::Lag(n as u64));
        let mut cursor = prepared
            .start_stream(
                WindowInvocationContext::partition(0, 0),
                WindowClass::Row { following: 0 },
                allocator.clone(),
                &control,
            )
            .unwrap();
        let retained = *body.get_or_insert(allocator.outstanding());
        assert!(retained > 0);
        assert_eq!(allocator.outstanding(), retained);
        for i in 0usize..3 {
            let result =
                advance(cursor.as_mut(), &input, row(i, 0..3, NoOthers), 0, &control).unwrap();
            match i.checked_sub(n) {
                None => assert!(matches!(
                    result,
                    WindowProgress::Complete(WindowRowResult::Null)
                )),
                Some(p) => assert!(
                    matches!(result, WindowProgress::Complete(WindowRowResult::Source {channel: VALUE, position}) if position == p)
                ),
            }
            assert_eq!(
                cursor.history(VALUE).from,
                (n > 0).then_some((i + 1).saturating_sub(n))
            );
            assert_eq!(cursor.history(OFFSET), WindowHistory::default());
        }
        drop(cursor);
        assert_eq!(allocator.outstanding(), 0);
        assert_eq!(allocator.reservation_totals(), (retained, retained));
    }
}

#[test]
fn lead_distinguishes_real_null_default_and_resumed_non_null_target() {
    let source: ArrayRef = Arc::new(Int32Array::from(vec![Some(99), Some(10), None]));
    let offsets: ArrayRef = Arc::new(Int64Array::from(vec![-1, 1, 0]));
    let defaults: ArrayRef = Arc::new(Int32Array::from(vec![99, 51, 52]));
    let input = Segments::new(vec![
        vec![source.clone(), offsets, defaults.clone()],
        vec![
            Arc::new(Int32Array::from(vec![99, 12])),
            Arc::new(Int64Array::from(vec![-1, 1])),
            Arc::new(Int32Array::from(vec![99, 53])),
        ],
    ]);
    let control = testkit::EvaluationRecorder::new(false, None);
    for ignore in [true, false] {
        input.reads.borrow_mut().clear();
        let prepared = prepare(
            "lead",
            &[column(&source), distance(false), column(&defaults)],
            ignore,
        );
        let allocator = Arc::new(CountingAllocator::new(usize::MAX));
        let mut cursor = prepared
            .start_stream(
                WindowInvocationContext::partition(0, 0),
                WindowClass::Partition,
                allocator.clone(),
                &control,
            )
            .unwrap();
        let body = allocator.outstanding();
        if ignore {
            for _ in 0..2 {
                assert!(matches!(
                    advance(cursor.as_mut(), &input, row(0, 0..3, NoOthers), 1, &control).unwrap(),
                    WindowProgress::Pending
                ));
            }
            assert!(allocator.outstanding() > body);
        }
        for (i, (expected, target)) in [
            (VALUE, if ignore { 2 } else { 1 }),
            (VALUE, 1),
            (WindowArgument::Logical(2), 2),
        ]
        .into_iter()
        .enumerate()
        {
            assert!(
                matches!(advance(cursor.as_mut(), &input, row(i, 0..3, NoOthers), 1, &control).unwrap(),
                WindowProgress::Complete(WindowRowResult::Source {channel, position}) if channel == expected && position == target)
            );
        }
        let addresses: Vec<_> = input
            .reads
            .borrow()
            .iter()
            .copied()
            .filter(|(c, _)| *c == OFFSET)
            .collect();
        assert_eq!(addresses, [(OFFSET, 0), (OFFSET, 1), (OFFSET, 2)]);
        drop(cursor);
        assert_eq!(allocator.outstanding(), 0);
    }
}

#[test]
fn a_missing_position_checks_the_single_synthetic_null_in_its_own_row() {
    use arrow_array::UnionArray;
    use arrow_buffer::ScalarBuffer;
    use arrow_schema::{DataType, Field, UnionFields};
    let fields = UnionFields::try_new([0], [Field::new("value", DataType::Int32, true)]).unwrap();
    let source: ArrayRef = Arc::new(
        UnionArray::try_new(
            fields,
            ScalarBuffer::from(vec![0_i8, 0, 0]),
            Some(ScalarBuffer::from(vec![0_i32, 1, 2])),
            vec![Arc::new(Int32Array::from(vec![99, 10, 20]))],
        )
        .unwrap(),
    );
    let input = Segments::new(vec![vec![source.clone()]]);
    let control = testkit::EvaluationRecorder::new(false, None);
    for name in ["lead", "first_value"] {
        let prepared = prepare(name, &[column(&source)], false);
        let mut cursor = prepared
            .start_stream(
                WindowInvocationContext::partition(0, 0),
                WindowClass::Partition,
                Arc::new(CountingAllocator::new(usize::MAX)),
                &control,
            )
            .unwrap();
        assert!(matches!(
            advance(cursor.as_mut(), &input, row(0, 1..2, NoOthers), 0, &control).unwrap(),
            WindowProgress::Complete(WindowRowResult::Source {
                channel: VALUE,
                position: 1
            })
        ));
        let Err(WindowEvaluationFailure::Kernel(error)) =
            advance(cursor.as_mut(), &input, row(1, 2..2, NoOthers), 0, &control)
        else {
            panic!("expected the original null-index refusal")
        };
        assert_eq!(
            error.failure_fact(),
            selected_copy::CopyError::Invalid("copy contract").failure_fact()
        );
        assert!(std::error::Error::source(&error).is_some());
    }
}

#[test]
fn run_end_encoding_is_rejected_before_the_plain_window_call() {
    use arrow_array::{RunArray, types::Int32Type};
    use arrow_schema::DataType;

    let runs: ArrayRef = Arc::new(
        RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![1, 3]),
            &Int32Array::from(vec![99, 10]),
        )
        .unwrap(),
    );
    assert!(matches!(
        selected_copy::preflight_take(runs.as_ref(), &[None], |_| Ok(())),
        Err(selected_copy::CopyError::Invalid(_))
    ));
    let control = testkit::EvaluationRecorder::new(false, None);
    for name in ["lead", "first_value"] {
        let prepared = prepare(name, &[column(&runs)], false);
        let contract = prepared.contract();
        assert_eq!(contract.result_type().data_type(), &DataType::Int32);
        // REE is an encoding, not the carrier of this frozen input.
        assert!(matches!(
            FullPartitionWindowInput::try_new(
                contract,
                runs.len(),
                &[EvaluatedArgument::Column(&runs)],
                &[],
                &control,
            ),
            Err(KernelFailure::InvalidProgram(_))
        ));
    }
}
