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
use arrow_array::{ArrayRef, Int32Array, Int64Array};
use novarocks_failure_types::FailureProjection;
use novarocks_function_types::kernel_failure::INVALID_FUNCTION_ARGUMENT;
use novarocks_functions::testkit::CountingAllocator;
use novarocks_functions::*;
use novarocks_scalar_types::WindowFrameExclusion::{CurrentRow, NoOthers};
use std::sync::Arc;

#[test]
fn repeated_wide_first_value_checks_only_the_selected_page() {
    let source = repeated_source();
    let prepared = prepare("first_value", &[column(&source)], false);
    let arguments = [EvaluatedArgument::Column(&source)];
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
}

#[test]
fn ignoring_nulls_resumes_at_the_next_candidate_and_remembers_a_prefix_winner() {
    let source: ArrayRef = Arc::new(Int32Array::from(vec![Some(99), None, None]));
    let input = Segments::new(vec![
        vec![source.clone()],
        vec![Arc::new(Int32Array::from(vec![
            Some(99),
            Some(12),
            None,
            None,
            Some(15),
        ]))],
    ]);
    let control = testkit::EvaluationRecorder::new(false, None);
    for name in ["first_value", "last_value"] {
        input.reads.borrow_mut().clear();
        let prepared = prepare(name, &[column(&source)], true);
        assert_eq!(prepared.access(), WindowAccess::Frame);
        let mut cursor = prepared
            .start_stream(
                WindowInvocationContext::partition(0, 0),
                WindowClass::Peer,
                Arc::new(CountingAllocator::new(usize::MAX)),
                &control,
            )
            .unwrap();
        let mut current = row(0, 0..5, NoOthers);
        current.peer.end = 5;
        for budget in [0, 1] {
            assert!(matches!(
                advance(cursor.as_mut(), &input, current, budget, &control).unwrap(),
                WindowProgress::Pending
            ));
        }
        for position in 0..5 {
            current.position = position;
            assert!(matches!(
                advance(cursor.as_mut(), &input, current, 1, &control).unwrap(),
                WindowProgress::Complete(WindowRowResult::Source {
                    channel: VALUE,
                    position: 2
                })
            ));
        }
        let first = name == "first_value";
        let probes = if first { [0, 1, 2] } else { [4, 3, 2] };
        assert_eq!(&*input.reads.borrow(), &probes.map(|p| (VALUE, p)));
        assert_eq!(
            cursor.history(VALUE),
            WindowHistory {
                from: (!first).then_some(5),
                selected: Some(2)
            }
        );
        let mut next = row(5, 0..6, NoOthers);
        next.peer_ordinal = 1;
        let result = advance(cursor.as_mut(), &input, next, 0, &control).unwrap();
        let target = if first { 2 } else { 5 };
        assert!(
            matches!(result, WindowProgress::Complete(WindowRowResult::Source {channel: VALUE, position}) if position == target)
        );
        assert_eq!(cursor.history(VALUE).selected, Some(target));
        assert_eq!(input.reads.borrow().len(), if first { 3 } else { 4 });
    }
}

#[test]
fn bounded_search_never_visits_the_excluded_winner_or_positions_outside_the_frame() {
    let source: ArrayRef = Arc::new(Int32Array::from(vec![
        Some(99),
        Some(10),
        None,
        Some(12),
        None,
        Some(14),
    ]));
    let input = Segments::new(vec![vec![source.clone()]]);
    let control = testkit::EvaluationRecorder::new(false, None);
    for name in ["first_value", "last_value"] {
        input.reads.borrow_mut().clear();
        let prepared = prepare(name, &[column(&source)], true);
        let mut cursor = prepared
            .start_stream(
                WindowInvocationContext::partition(0, 0),
                WindowClass::Partition,
                Arc::new(CountingAllocator::new(usize::MAX)),
                &control,
            )
            .unwrap();
        let current = row(2, 1..4, CurrentRow);
        assert!(matches!(
            advance(cursor.as_mut(), &input, current, 0, &control).unwrap(),
            WindowProgress::Pending
        ));
        assert!(matches!(
            advance(cursor.as_mut(), &input, current, 1, &control).unwrap(),
            WindowProgress::Complete(WindowRowResult::Null)
        ));
        let probes = if name == "first_value" {
            [1, 3]
        } else {
            [3, 1]
        };
        assert_eq!(&*input.reads.borrow(), &probes.map(|p| (VALUE, p)));
    }
}

#[test]
fn nth_value_checks_its_index_after_an_empty_raw_frame_and_before_exclusion() {
    let source: ArrayRef = Arc::new(Int32Array::from(vec![99, 10, 11, 12]));
    let offsets: ArrayRef = Arc::new(Int64Array::from(vec![99, 0, 2, 0]));
    let input = Segments::new(vec![vec![source.clone(), offsets]]);
    let control = testkit::EvaluationRecorder::new(false, None);
    let allocator = Arc::new(CountingAllocator::new(usize::MAX));
    let prepared = prepare("nth_value", &[column(&source), distance(true)], true);
    let mut cursor = prepared
        .start_stream(
            WindowInvocationContext::partition(0, 0),
            WindowClass::Partition,
            allocator.clone(),
            &control,
        )
        .unwrap();
    let body = allocator.outstanding();
    assert!(body > 0);
    assert!(matches!(
        advance(
            cursor.as_mut(),
            &input,
            row(0, 0..0, CurrentRow),
            0,
            &control
        )
        .unwrap(),
        WindowProgress::Complete(WindowRowResult::Null)
    ));
    assert!(input.reads.borrow().is_empty());
    assert_eq!(allocator.outstanding(), body);
    let current = row(1, 0..3, CurrentRow);
    assert!(matches!(
        advance(cursor.as_mut(), &input, current, 1, &control).unwrap(),
        WindowProgress::Pending
    ));
    assert!(matches!(
        advance(cursor.as_mut(), &input, current, 2, &control).unwrap(),
        WindowProgress::Complete(WindowRowResult::Source {
            channel: VALUE,
            position: 2
        })
    ));
    assert_eq!(
        input
            .reads
            .borrow()
            .iter()
            .filter(|(c, _)| *c == OFFSET)
            .count(),
        1
    );
    let Err(WindowEvaluationFailure::Kernel(error)) = advance(
        cursor.as_mut(),
        &input,
        row(2, 2..3, CurrentRow),
        0,
        &control,
    ) else {
        panic!("expected invalid n for the nonempty raw frame")
    };
    assert_eq!(error.failure_fact().reason(), INVALID_FUNCTION_ARGUMENT);
    drop(cursor);
    assert_eq!(allocator.outstanding(), 0);
}

#[test]
fn moving_bounds_retire_an_expired_winner_and_keep_unvisited_preceding_rows() {
    use novarocks_scalar_types::{WindowBound, WindowFrame, WindowFrameUnits};
    let source: ArrayRef = Arc::new(Int32Array::from(vec![
        Some(99),
        None,
        Some(10),
        None,
        None,
        Some(20),
        Some(30),
    ]));
    let input = Segments::new(vec![vec![source.clone()]]);
    let control = testkit::EvaluationRecorder::new(false, None);
    for (name, prefix, expected) in [
        (
            "first_value",
            false,
            [None, Some(1), Some(1), None, Some(4), Some(4)],
        ),
        (
            "last_value",
            false,
            [None, Some(1), Some(1), None, Some(4), Some(5)],
        ),
        (
            "first_value",
            true,
            [None, None, Some(1), Some(1), Some(1), Some(1)],
        ),
        (
            "last_value",
            true,
            [None, None, Some(1), Some(1), Some(1), Some(4)],
        ),
    ] {
        let frame = WindowFrame {
            units: WindowFrameUnits::Rows,
            start: if prefix {
                WindowBound::UnboundedPreceding
            } else {
                WindowBound::Preceding(())
            },
            end: if prefix {
                WindowBound::Preceding(())
            } else {
                WindowBound::CurrentRow
            },
            exclusion: NoOthers,
        };
        let prepared = prepare_with_frame(name, &[column(&source)], true, Some(frame));
        let class = prepared
            .access()
            .classify(true, prepared.contract().options(), [Some(1); 2]);
        assert_eq!(class, WindowClass::Row { following: 0 });
        let mut cursor = prepared
            .start_stream(
                WindowInvocationContext::partition(0, 0),
                class,
                Arc::new(CountingAllocator::new(usize::MAX)),
                &control,
            )
            .unwrap();
        for (i, target) in expected.into_iter().enumerate() {
            let raw = if prefix {
                0..i
            } else {
                i.saturating_sub(1)..i + 1
            };
            let result = advance(
                cursor.as_mut(),
                &input,
                row(i, raw.clone(), NoOthers),
                1,
                &control,
            )
            .unwrap();
            match target {
                Some(p) => assert!(
                    matches!(result,WindowProgress::Complete(WindowRowResult::Source{channel: VALUE,position}) if position == p)
                ),
                None => assert!(matches!(
                    result,
                    WindowProgress::Complete(WindowRowResult::Null)
                )),
            }
            let history = cursor.history(VALUE);
            if prefix {
                let first_chosen = name == "first_value" && target.is_some();
                assert_eq!(history.from, (!first_chosen).then_some(raw.end));
                assert_eq!(history.selected, target);
            } else {
                assert_eq!(history.from, Some(raw.start));
            }
        }
    }
}
