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

//! ALL settles every left occurrence once and delivers its own values.
use super::fixtures::{Fixture, TEST_TAIL_ROWS, turn};
use crate::exec::{
    chunk::Chunk,
    pipeline::{
        driver_step::WorkPages,
        operator::{ExitReason, Operator},
        operator_exit::test_support::exit_now,
        step::NextStep,
        test_driver::TestDriver,
    },
    shared_stage::tail_ranges::TailClaim,
};
use arrow::{
    array::{Array, ArrayRef, Float64Array, Int32Array, StringArray},
    datatypes::DataType,
};
use novarocks_connector_api::connector::ScanOutputPolicy;
use novarocks_local_program::SetOpKind;
use novarocks_scalar_types::FunctionValueType;
use std::{collections::BTreeMap, num::NonZeroU32, sync::Arc};

/// Run every tail in turn, with pages small enough to split one key's rows.
fn drain(fixture: &Fixture, tails: usize, page_rows: u32) -> Vec<Chunk> {
    let pages = WorkPages::new(ScanOutputPolicy {
        max_rows: NonZeroU32::new(page_rows).unwrap(),
        soft_target_new_column_bytes: 1 << 20,
    });
    let mut operators: Vec<_> = (0..tails).map(|_| fixture.tail_operator()).collect();
    let mut output = Vec::new();
    let mut open = vec![true; tails];
    for _ in 0..100_000 {
        for (operator, open) in operators.iter_mut().zip(&mut open) {
            if !*open {
                continue;
            }
            let step =
                TestDriver::with_pages(operator.as_mut(), fixture.runtime.error_state(), pages)
                    .drive()
                    .unwrap();
            if let Some(chunk) = step.output {
                assert!(chunk.len() <= page_rows as usize);
                output.push(chunk);
            }
            *open = !matches!(step.next, NextStep::Finished);
        }
        if !open.contains(&true) {
            for operator in &mut operators {
                exit_now(operator.as_mut(), ExitReason::Finished).unwrap();
            }
            return output;
        }
    }
    panic!("every tail must finish");
}

fn ints(output: &[Chunk]) -> BTreeMap<i32, usize> {
    let mut counts = BTreeMap::new();
    for chunk in output {
        let column = chunk.columns()[0]
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        for value in column.values() {
            *counts.entry(*value).or_default() += 1;
        }
    }
    counts
}

fn bits(output: &[Chunk]) -> Vec<u64> {
    let mut bits: Vec<_> = output
        .iter()
        .flat_map(|chunk| {
            let column = chunk.columns()[0]
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            column
                .values()
                .iter()
                .map(|value| value.to_bits())
                .collect::<Vec<_>>()
        })
        .collect();
    bits.sort();
    bits
}

#[test]
fn competing_tails_settle_one_hot_key_once_per_occurrence() {
    let hot = |rows| Arc::new(Int32Array::from(vec![7; rows])) as ArrayRef;
    for (kind, expected) in [(SetOpKind::IntersectAll, 900), (SetOpKind::ExceptAll, 0)] {
        let fixture = Fixture::new(kind, &FunctionValueType::new(DataType::Int32, false), 2);
        fixture.input(0, hot(1100));
        fixture.input(1, hot(700));
        fixture.finalize(&mut fixture.workers());
        // The second probe input sees its rows from both of its drivers.
        fixture.probe(0, 0, hot(1000));
        fixture.probe(1, 2, hot(400));
        fixture.probe(1, 3, hot(500));
        fixture.probe(0, 1, hot(300));
        // INTERSECT ALL: min(1800, 1300, 900). EXCEPT ALL: 1800 - 1300 - 900.
        let output = drain(&fixture, 3, 37);
        assert_eq!(output.iter().map(Chunk::len).sum::<usize>(), expected);
        assert!(fixture.frame.tails_drained().unwrap());
    }
}

#[test]
fn interleaved_keys_keep_their_own_rows_across_output_pages() {
    // Keys too far apart for direct integer storage, so rows are grouped by
    // hash partition and leave their input order.
    let rows = |copies: i32| {
        Arc::new(Int32Array::from_iter_values(
            (0..copies * 60).map(|row| (row % 60) * 30_000_001),
        )) as ArrayRef
    };
    let none = || Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef;
    for (kind, copies) in [(SetOpKind::IntersectAll, 2), (SetOpKind::ExceptAll, 3)] {
        let fixture = Fixture::new(kind, &FunctionValueType::new(DataType::Int32, false), 1);
        fixture.input(0, rows(3));
        fixture.input(1, rows(2));
        fixture.finalize(&mut fixture.workers());
        fixture.probe(0, 0, rows(2));
        fixture.probe(0, 1, none());
        let expected = (0..60).map(|key| (key * 30_000_001, copies)).collect();
        assert_eq!(ints(&drain(&fixture, 2, 7)), expected, "{kind:?}");
    }
}

#[test]
fn an_empty_probe_input_leaves_no_common_row_and_removes_nothing() {
    let rows = || Arc::new(Int32Array::from(vec![1, 1, 2, 3, 3, 3])) as ArrayRef;
    let none = || Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef;
    for (kind, expected) in [
        (SetOpKind::IntersectAll, BTreeMap::new()),
        (
            SetOpKind::ExceptAll,
            BTreeMap::from([(1, 1), (2, 1), (3, 3)]),
        ),
    ] {
        let fixture = Fixture::new(kind, &FunctionValueType::new(DataType::Int32, false), 2);
        fixture.input(0, rows());
        fixture.input(1, none());
        fixture.finalize(&mut fixture.workers());
        fixture.probe(0, 0, Arc::new(Int32Array::from(vec![1])));
        fixture.probe(0, 1, none());
        fixture.probe(1, 2, none());
        fixture.probe(1, 3, none());
        assert_eq!(ints(&drain(&fixture, 3, 2)), expected);
    }
}

#[test]
fn delivered_rows_keep_the_values_of_the_left_input() {
    let ty = FunctionValueType::new(DataType::Float64, false);
    let floats = |values: Vec<f64>| Arc::new(Float64Array::from(values)) as ArrayRef;
    let (plus, minus) = (0f64.to_bits(), (-0f64).to_bits());
    // (operation, right rows, number of delivered rows)
    for (kind, right, rows) in [
        (SetOpKind::ExceptAll, vec![2.], 4),
        (SetOpKind::IntersectAll, vec![0., 0., 0., 0.], 4),
        (SetOpKind::ExceptAll, vec![0.], 3),
        (SetOpKind::IntersectAll, vec![-0., -0., -0.], 3),
    ] {
        let fixture = Fixture::new(kind, &ty, 1);
        fixture.input(0, floats(vec![0., -0.]));
        fixture.input(1, floats(vec![-0., -0.]));
        fixture.finalize(&mut fixture.workers());
        fixture.probe(0, 0, floats(right));
        fixture.probe(0, 1, floats(vec![]));
        let output = bits(&drain(&fixture, 2, 1));
        let count = |sign| output.iter().filter(|bits| **bits == sign).count();
        assert_eq!(output.len(), rows, "{kind:?}");
        assert_eq!(count(plus) + count(minus), rows, "{kind:?}");
        // A partial result picks among equal rows, never more than there were.
        assert!(
            count(plus) <= 1 && count(minus) <= 3,
            "{kind:?}: {output:?}"
        );
    }
}

#[test]
fn a_finished_tail_releases_the_left_rows() {
    let fixture = Fixture::new(
        SetOpKind::ExceptAll,
        &FunctionValueType::new(DataType::Utf8, false),
        1,
    );
    let left = Arc::new(StringArray::from(vec!["kept row"; 40]));
    let retained = Arc::downgrade(&left);
    fixture.input(0, left);
    fixture.input(1, Arc::new(StringArray::from(Vec::<&str>::new())));
    fixture.finalize(&mut fixture.workers());
    assert!(retained.upgrade().is_some());
    fixture.probe(0, 0, Arc::new(StringArray::from(vec!["kept row"])));
    fixture.probe(0, 1, Arc::new(StringArray::from(Vec::<&str>::new())));
    let tracker = fixture.tracker.clone();
    let output = drain(&fixture, 1, 16);
    assert_eq!(output.iter().map(Chunk::len).sum::<usize>(), 39);
    drop(fixture);
    drop(output);
    assert!(retained.upgrade().is_none());
    assert_eq!(tracker.current(), 0);
}

#[test]
fn released_demand_drops_a_partly_filled_page() {
    let fixture = Fixture::new(
        SetOpKind::ExceptAll,
        &FunctionValueType::new(DataType::Int32, false),
        1,
    );
    let none = || Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef;
    fixture.input(0, Arc::new(Int32Array::from_iter_values(0..500)));
    fixture.input(1, none());
    fixture.finalize(&mut fixture.workers());
    fixture.probe(0, 0, none());
    fixture.probe(0, 1, none());
    let mut tail = fixture.tail_operator();
    let first = tail_step(tail.as_mut(), &fixture);
    assert!(first.is_some_and(|chunk| chunk.len() == 64));
    fixture.handoff.close_consumer(0);
    fixture.handoff.close_consumer(1);
    assert!(tail_step(tail.as_mut(), &fixture).is_none());
    exit_now(tail.as_mut(), ExitReason::Finished).unwrap();
    assert!(matches!(
        fixture
            .frame
            .claim_tail(TEST_TAIL_ROWS, &fixture.work())
            .unwrap(),
        TailClaim::Withdrawn
    ));
    assert!(fixture.runtime.error().is_none());
}

fn tail_step(tail: &mut dyn Operator, fixture: &Fixture) -> Option<Chunk> {
    for _ in 0..64 {
        let step = TestDriver::with_pages(tail, fixture.runtime.error_state(), turn().pages())
            .drive()
            .unwrap();
        if step.output.is_some() || matches!(step.next, NextStep::Finished) {
            return step.output;
        }
    }
    panic!("the tail makes progress");
}
