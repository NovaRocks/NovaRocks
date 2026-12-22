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

use super::{super::JoinPairRow, phased_probe::PairPage};
use crate::exec::{
    chunk::Chunk,
    operators::{family_fixture::int64_rows, hashjoin::join_completion::tests::fixture},
    pipeline::{
        builder::{with_hash_probe, with_open_nested_mark_probe},
        driver_step::{DriverStep, DriverTurn, WorkPages},
        operator::{ExitProgress, Operator},
        step::NextStep,
    },
};
use crate::runtime::{runtime_state::RuntimeState, task::ExecutionFailure};
use novarocks_connector_api::connector::{ENGINE_OUTPUT_POLICY, ScanOutputPolicy};
use novarocks_failure_types::{FailureClass, FailureProjection};
use novarocks_functions::KernelFailure;
use novarocks_value_arrays::decode::ValueConversionContext;
use std::num::{NonZeroU32, NonZeroU64};

fn drain_after_eos(
    probe: &mut dyn Operator,
    runtime: &RuntimeState,
    pages: WorkPages,
) -> Vec<Chunk> {
    let error = runtime.error_state();
    let mut turn = DriverTurn::with_pages(NonZeroU64::MIN, pages);
    let mut conversions = ValueConversionContext::default();
    probe
        .finish(&mut DriverStep::new(&error, &mut turn, &mut conversions))
        .unwrap();
    let mut output = Vec::new();
    for _ in 0..1_000 {
        let result = probe
            .drive(&mut DriverStep::new(&error, &mut turn, &mut conversions))
            .unwrap();
        if let Some(chunk) = result.output {
            assert!(chunk.len() <= pages.rows());
            output.push(chunk);
        }
        match result.next {
            NextStep::Runnable => {}
            NextStep::Finished => {
                let after_eos = probe
                    .drive(&mut DriverStep::new(&error, &mut turn, &mut conversions))
                    .unwrap();
                assert!(matches!(after_eos.next, NextStep::Finished));
                assert!(after_eos.output.is_none());
                return output;
            }
            other => panic!("accepted probe work must continue to EOS, observed {other:?}"),
        }
    }
    panic!("hash probe cursor did not reach EOS");
}

#[test]
fn duplicate_matches_across_work_pages_keep_eos_behind_the_cursor() {
    let probe_rows = (0..5)
        .map(|value| (Some(1), Some(value)))
        .collect::<Vec<_>>();
    let build_rows = (10..19)
        .map(|value| (Some(1), Some(value)))
        .collect::<Vec<_>>();
    with_hash_probe(&probe_rows, &build_rows, |probe, runtime, _, expected| {
        let pages = WorkPages::new(ScanOutputPolicy {
            max_rows: NonZeroU32::new(4).unwrap(),
            ..ENGINE_OUTPUT_POLICY
        });
        let output = drain_after_eos(probe, runtime, pages);
        assert!(output.len() > 1);
        let mut rows = int64_rows(&output);
        rows.sort();
        assert_eq!(rows, expected);
        output
    });
}

#[test]
fn nested_loop_mark_cancel_releases_an_open_probe_and_its_build_pages() {
    with_open_nested_mark_probe(|probe, runtime| {
        probe.cancel();
        assert!(runtime.error().is_none());
    });
}

#[test]
fn cancel_compiled_hash_probe_stops_at_the_next_page_and_retires_the_cursor() {
    let probe_rows = [(Some(1), Some(20))];
    let build_rows = (0..600)
        .map(|value| (Some(1), Some(value)))
        .collect::<Vec<_>>();
    with_hash_probe(&probe_rows, &build_rows, |probe, runtime, tracker, _| {
        let error = runtime.error_state();
        let pages = WorkPages::new(ScanOutputPolicy {
            max_rows: NonZeroU32::new(4).unwrap(),
            ..ENGINE_OUTPUT_POLICY
        });
        let mut turn = DriverTurn::with_pages(NonZeroU64::MIN, pages);
        let mut conversions = ValueConversionContext::default();
        let page = probe
            .drive(&mut DriverStep::new(&error, &mut turn, &mut conversions))
            .expect("first real hash probe page");
        assert!(matches!(page.next, NextStep::Runnable));
        assert!(
            page.output
                .as_ref()
                .is_none_or(|chunk| chunk.len() <= pages.rows())
        );
        drop(page);
        assert!(tracker.current() > 0);

        let cancellation: ExecutionFailure = KernelFailure::Cancelled.into();
        error.set_error(cancellation.clone());
        let Err(observed) = probe.drive(&mut DriverStep::new(&error, &mut turn, &mut conversions))
        else {
            panic!("the active probe must observe the original cancellation before publishing");
        };
        assert!(observed.same_occurrence(&cancellation));
        probe.begin_exit().unwrap();
        assert!(matches!(
            probe.observe_exit().progress,
            ExitProgress::Exited
        ));
        probe.close().unwrap();
        assert!(error.error().unwrap().same_occurrence(&cancellation));
        Vec::new()
    });
}

#[test]
fn zero_and_one_match_fit_without_funding_a_full_work_page() {
    let build_rows = [(Some(1), Some(10))];
    let full_pair_page = WorkPages::ENGINE.rows() * size_of::<JoinPairRow>();
    for key in [1, 2] {
        let probe_rows = [(Some(key), Some(20))];
        let mut required_bytes = 0;
        with_hash_probe(
            &probe_rows,
            &build_rows,
            |probe, runtime, tracker, expected| {
                let before = tracker.current();
                let output = drain_after_eos(probe, runtime, WorkPages::ENGINE);
                assert_eq!(int64_rows(&output), expected);
                required_bytes = usize::try_from(tracker.peak() - before).unwrap();
                output
            },
        );
        // Include the original key conversion and result allocations. A
        // full pair-page reservation would exceed the measured envelope.
        let headroom = required_bytes.next_power_of_two();
        assert!(
            headroom < full_pair_page,
            "probe requested {required_bytes} bytes"
        );
        with_hash_probe(
            &probe_rows,
            &build_rows,
            |probe, runtime, tracker, expected| {
                tracker.reject_above(tracker.current() + i64::try_from(headroom).unwrap());
                let output = drain_after_eos(probe, runtime, WorkPages::ENGINE);
                assert_eq!(int64_rows(&output), expected);
                output
            },
        );
    }
}

#[test]
fn pair_growth_admits_old_and_new_storage_without_charging_previous_backings() {
    let (owner, tracker) = fixture();
    let base = tracker.current();
    let row_bytes = size_of::<JoinPairRow>() as i64;
    tracker.reject_above(base + 6 * row_bytes);
    let mut page = PairPage::new(owner.as_ref());

    for row in 0..4 {
        page.push(JoinPairRow {
            probe: Some(row),
            build: None,
        })
        .unwrap();
    }
    assert_eq!(tracker.current(), base + 4 * row_bytes);
    let failure = page
        .push(JoinPairRow {
            probe: Some(4),
            build: None,
        })
        .unwrap_err();
    assert_eq!(failure.failure_fact().class(), FailureClass::Resource);
    assert_eq!(page.rows().len(), 4);
    assert_eq!(page.rows().last().unwrap().probe, Some(3));
    assert_eq!(tracker.current(), base + 4 * row_bytes);
    drop(page);
    assert_eq!(tracker.current(), base);
}

// The E and F operators have exited before this callback. Sparse keys force
// Hash storage and both physical duplicate matches must remain available.
#[test]
fn probe_keeps_charged_hash_build_after_both_build_operators_exit() {
    with_hash_probe(
        &[(Some(1), Some(7))],
        &[
            (Some(1), Some(2)),
            (Some(1), Some(3)),
            (Some(i64::MAX), Some(4)),
        ],
        |probe, runtime, _, expected| {
            let query = runtime.query_memory().unwrap().memory_context().query();
            assert!(query.top_consumers().into_iter().any(|entry| entry.consumer
                == novarocks_memory::MemoryConsumer::Named("HashBuilderOperator")
                && entry.bytes > 0));
            let output = drain_after_eos(probe, runtime, WorkPages::new(ENGINE_OUTPUT_POLICY));
            let mut rows = int64_rows(&output);
            rows.sort();
            assert_eq!(rows, expected);
            output
        },
    );
}
