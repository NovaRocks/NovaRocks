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

use super::{
    super::{JoinPairRow, JoinParticipants},
    CompiledJoinFrame, JoinFinalizeSourceOperatorFactory, JoinInputSinkOperatorFactory,
    frame_fixture_chunks,
    phased_probe::{PairPage, ProbeWork, take_probe_work},
};
use crate::exec::{
    chunk::Chunk,
    operators::{
        aggregate_fixture::runtime_construction_factory,
        family_fixture::{self, constant_sources, int64, int64_rows},
        hashjoin::join_completion::tests::fixture,
        local_exchange::LocalExchange,
    },
    pipeline::{
        builder::{
            OpenHashProbes, ProbeResidual, run_selected_hash_join, with_hash_probe,
            with_open_nested_mark_probe,
        },
        driver_step::{DriverStep, DriverTurn, WorkPages},
        operator::{ExitReason, Operator},
        operator_exit::test_support::{ExitProbe, exit_now},
        operator_factory::OperatorFactory,
        step::NextStep,
        test_driver::TestDriver,
    },
};
use crate::runtime::{
    layout_probe::LayoutProbe, runtime_state::RuntimeState, task::ExecutionFailure,
};
use novarocks_connector_api::connector::{ENGINE_OUTPUT_POLICY, ScanOutputPolicy};
use novarocks_failure_types::{FailureClass, FailureProjection};
use novarocks_functions::KernelFailure;
use novarocks_local_program::LocalProgram;
use novarocks_physical_plan::{
    ConstantPools, FragmentId, JoinKind, JoinSide, NestLoopJoinDistribution, NodeKind, ValueOrigin,
};
use novarocks_value_arrays::decode::ValueConversionContext;
use std::{
    num::{NonZeroU32, NonZeroU64, NonZeroUsize},
    sync::{Arc, Mutex, mpsc},
    time::Duration,
};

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

// Run the compiler's output layout through the private probe and tail pipelines.
#[test]
fn selected_hash_results_keep_matches_predicate_inputs_and_unmatched_build_rows() {
    let left = [(Some(1), Some(10)), (Some(2), Some(20)), (None, Some(30))];
    let right = [(Some(1), Some(7)), (Some(1), Some(9)), (Some(3), Some(11))];
    let run =
        |kind, ordinals: &[usize]| run_selected_hash_join(kind, false, &left, &right, ordinals);
    assert_eq!(run(JoinKind::Inner, &[1]), [vec![Some(10)], vec![Some(10)]]);
    assert_eq!(run(JoinKind::Inner, &[]), [vec![], vec![]]);
    assert_eq!(
        run(JoinKind::FullOuter, &[1]),
        [
            vec![None],
            vec![Some(10)],
            vec![Some(10)],
            vec![Some(20)],
            vec![Some(30)],
        ]
    );
    assert_eq!(
        run(JoinKind::FullOuter, &[3, 1]),
        [
            vec![None, Some(20)],
            vec![None, Some(30)],
            vec![Some(7), Some(10)],
            vec![Some(9), Some(10)],
            vec![Some(11), None],
        ]
    );
    assert_eq!(
        run(JoinKind::RightSemi, &[1]),
        [vec![Some(7)], vec![Some(9)]]
    );
    assert_eq!(run(JoinKind::RightAnti, &[1]), [vec![Some(11)]]);

    // Only the predicate left.v < right.x reads right.x.
    let filtered = [(Some(1), Some(7)), (Some(1), Some(19))];
    assert_eq!(
        run_selected_hash_join(JoinKind::Inner, true, &left, &filtered, &[1]),
        [vec![Some(10)]]
    );
    assert_eq!(
        run_selected_hash_join(JoinKind::Inner, true, &left, &filtered, &[]),
        [vec![]]
    );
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
        exit_now(probe, ExitReason::Canceled).unwrap();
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
        exit_now(probe, ExitReason::Canceled).unwrap();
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

type Row = (Option<i64>, Option<i64>);
/// Sorted output rows, and the work done for each input batch.
type ProbeRun = (Vec<Vec<Option<i64>>>, Vec<ProbeWork>);

fn pages(rows: u32) -> WorkPages {
    WorkPages::new(ScanOutputPolicy {
        max_rows: NonZeroU32::new(rows).unwrap(),
        ..ENGINE_OUTPUT_POLICY
    })
}

/// Drive one probe through its batches and report the pairs and marks it did.
fn run_probe(
    probe: &mut dyn Operator,
    runtime: &RuntimeState,
    pages: WorkPages,
    batches: Vec<Chunk>,
) -> Result<ProbeRun, ExecutionFailure> {
    take_probe_work();
    let mut driver = TestDriver::with_pages(probe, runtime.error_state(), pages);
    let mut output = Vec::new();
    let mut work = Vec::new();
    for batch in batches {
        output.extend(driver.input_and_collect(batch)?);
        work.push(take_probe_work());
    }
    driver.signal_eos()?;
    output.extend(driver.collect_until_finished()?);
    let mut rows = int64_rows(&output);
    rows.sort();
    Ok((rows, work))
}

// Every key has 40 kept rows. However often a key is probed, its group is
// marked once and later probes only read the first bit.
#[test]
fn repeated_probe_keys_mark_each_build_group_once() {
    let keys = 25;
    let build = (0..keys * 40)
        .map(|row| (Some(row % keys), Some(row)))
        .collect::<Vec<Row>>();
    for (probed_keys, rounds) in [(keys, 1), (keys, 10), (keys, 100), (10, 10)] {
        let batch = (0..probed_keys * rounds)
            .map(|row| (Some(row % probed_keys), Some(0)))
            .collect::<Vec<Row>>();
        for (kind, side) in [
            (JoinKind::LeftSemi, JoinSide::Left),
            (JoinKind::LeftAnti, JoinSide::Left),
            (JoinKind::RightSemi, JoinSide::Right),
            (JoinKind::RightAnti, JoinSide::Right),
        ] {
            let mut open = OpenHashProbes::new(kind, side, ProbeResidual::None, &build, 1);
            let chunk = open.batch(&batch);
            let (rows, work) = run_probe(
                open.probes[0].as_mut(),
                &open.runtime,
                pages(64),
                vec![chunk],
            )
            .unwrap();
            assert!(rows.is_empty(), "only a tail outputs kept build rows");
            assert_eq!(
                work,
                [ProbeWork {
                    first_reads: batch.len(),
                    first_attempts: probed_keys as usize,
                    groups_claimed: probed_keys as usize,
                    group_rows_marked: probed_keys as usize * 40,
                    compared_pairs: 0,
                }],
                "{kind:?}"
            );
            let expected = build
                .iter()
                .map(|row| row.0.unwrap() < probed_keys)
                .collect::<Vec<_>>();
            assert_eq!(open.marked(build.len()), expected);
            open.close(ExitReason::Finished);
        }
    }
}

#[test]
fn concurrent_probes_share_one_claim_per_build_group() {
    let keys = 25;
    let build = (0..keys * 40)
        .map(|row| (Some(row % keys), Some(row)))
        .collect::<Vec<Row>>();
    let batch = (0..keys * 10)
        .map(|row| (Some(row % keys), Some(0)))
        .collect::<Vec<Row>>();
    let mut open = OpenHashProbes::new(
        JoinKind::LeftSemi,
        JoinSide::Left,
        ProbeResidual::None,
        &build,
        4,
    );
    let chunks = (0..4).map(|_| open.batch(&batch)).collect::<Vec<_>>();
    let runtime = &open.runtime;
    let work = std::thread::scope(|scope| {
        let running = open
            .probes
            .iter_mut()
            .zip(chunks)
            .map(|(probe, chunk)| {
                scope.spawn(move || {
                    run_probe(probe.as_mut(), runtime, pages(16), vec![chunk])
                        .unwrap()
                        .1[0]
                })
            })
            .collect::<Vec<_>>();
        running
            .into_iter()
            .map(|probe| probe.join().unwrap())
            .collect::<Vec<_>>()
    });
    let sum = |field: fn(&ProbeWork) -> usize| work.iter().map(field).sum::<usize>();
    assert_eq!(sum(|work| work.first_reads), 4 * batch.len());
    assert!((25..=100).contains(&sum(|work| work.first_attempts)));
    assert_eq!(sum(|work| work.groups_claimed), 25);
    assert_eq!(sum(|work| work.group_rows_marked), 1_000);
    assert!(open.marked(build.len()).into_iter().all(|marked| marked));
    open.close(ExitReason::Finished);
}

// A page of two visits starts the row and claims its first build row. The
// other probe then finishes the same key without marking the open remainder.
#[test]
fn a_paused_group_stays_with_the_probe_that_claimed_it() {
    let build = vec![(Some(7), Some(1)); 9];
    let open_group = || {
        let mut open = OpenHashProbes::new(
            JoinKind::LeftAnti,
            JoinSide::Left,
            ProbeResidual::None,
            &build,
            2,
        );
        let chunk = open.batch(&[(Some(7), None)]);
        take_probe_work();
        let error = open.runtime.error_state();
        let mut first = TestDriver::with_pages(open.probes[0].as_mut(), error, pages(2));
        first.accept_without_output(chunk).unwrap();
        // Looking the key up takes steps of its own before the first mark.
        let marked = (0..8)
            .map(|_| {
                let step = first.drive().unwrap();
                assert!(step.output.is_none());
                assert!(matches!(step.next, NextStep::Runnable));
                take_probe_work().group_rows_marked
            })
            .find(|marked| *marked > 0);
        assert_eq!(marked, Some(1));
        open
    };

    let mut open = open_group();
    let chunk = open.batch(&[(Some(7), None), (Some(7), None)]);
    let (_, other) = run_probe(
        open.probes[1].as_mut(),
        &open.runtime,
        pages(2),
        vec![chunk],
    )
    .unwrap();
    assert_eq!(
        other,
        [ProbeWork {
            first_reads: 2,
            ..ProbeWork::default()
        }]
    );
    assert_eq!(open.marked(9).iter().filter(|marked| **marked).count(), 1);
    let error = open.runtime.error_state();
    // The end of its input does not end the first probe before its group.
    let mut first = TestDriver::with_pages(open.probes[0].as_mut(), error.clone(), pages(2));
    first.signal_eos().unwrap();
    let step = first.drive().unwrap();
    assert!(matches!(step.next, NextStep::Runnable));
    assert!(!open.marked(9).into_iter().all(|marked| marked));
    let mut first = TestDriver::with_pages(open.probes[0].as_mut(), error, pages(2));
    assert!(first.collect_until_finished().unwrap().is_empty());
    assert!(open.marked(9).into_iter().all(|marked| marked));
    open.close(ExitReason::Finished);

    let mut open = open_group();
    let error = open.runtime.error_state();
    let mut conversions = ValueConversionContext::default();
    let mut turn = DriverTurn::with_pages(NonZeroU64::MIN, pages(2));
    let mut steps = 0;
    loop {
        let step = open.probes[0]
            .drive(&mut DriverStep::new(&error, &mut turn, &mut conversions))
            .unwrap();
        steps += 1;
        if matches!(step.next, NextStep::NeedInput) {
            break;
        }
    }
    assert!(steps >= 4, "eight remaining rows take at least four pages");
    let work = take_probe_work();
    assert_eq!((work.first_reads, work.group_rows_marked), (0, 8));
    assert!(open.marked(9).into_iter().all(|marked| marked));
    open.close(ExitReason::Finished);

    let mut open = open_group();
    let cancellation: ExecutionFailure = KernelFailure::Cancelled.into();
    open.runtime.error_state().set_error(cancellation.clone());
    let error = open.runtime.error_state();
    let mut first = TestDriver::with_pages(open.probes[0].as_mut(), error, pages(2));
    let Err(observed) = first.drive() else {
        panic!("a cancelled probe must not finish its group");
    };
    assert!(observed.same_occurrence(&cancellation));
    assert!(
        open.completion_error()
            .unwrap()
            .same_occurrence(&cancellation)
    );
    open.close(ExitReason::Canceled);
}

// Kept rows (key, x) are the build and x < y decides. A settled row is not
// compared again, while a row without a match meets every candidate.
#[test]
fn settled_build_rows_are_not_compared_again() {
    let kept = [(Some(1), Some(5)), (Some(1), Some(5)), (Some(1), Some(20))];
    let batch = |values: &[Option<i64>]| values.iter().map(|y| (Some(1), *y)).collect::<Vec<Row>>();
    for kind in [JoinKind::LeftSemi, JoinKind::LeftAnti] {
        let cases = [
            (
                vec![
                    batch(&[Some(10), Some(10)]),
                    batch(&[Some(10); 2]),
                    batch(&[Some(30)]),
                ],
                vec![6, 2, 1],
                [true; 3],
            ),
            (
                vec![
                    batch(&[Some(0), None]),
                    batch(&[Some(5); 4]),
                    batch(&[None]),
                ],
                vec![6, 12, 3],
                [false; 3],
            ),
        ];
        for (batches, compared, marked) in cases {
            let mut open =
                OpenHashProbes::new(kind, JoinSide::Left, ProbeResidual::LessThan, &kept, 1);
            let chunks = batches.iter().map(|rows| open.batch(rows)).collect();
            let (_, work) =
                run_probe(open.probes[0].as_mut(), &open.runtime, pages(64), chunks).unwrap();
            let pairs = work
                .iter()
                .map(|work| work.compared_pairs)
                .collect::<Vec<_>>();
            assert_eq!(pairs, compared);
            assert_eq!(open.marked(3), marked);
            open.close(ExitReason::Finished);
        }
    }
}

#[test]
fn a_refused_pair_page_fails_the_probe_before_any_tail_can_read_marks() {
    let kept = vec![(Some(1), Some(5)); 64];
    let mut open = OpenHashProbes::new(
        JoinKind::LeftSemi,
        JoinSide::Left,
        ProbeResidual::LessThan,
        &kept,
        1,
    );
    let chunk = open.batch(&[(Some(1), Some(9))]);
    let error = open.runtime.error_state();
    let mut driver = TestDriver::with_pages(open.probes[0].as_mut(), error, pages(64));
    driver.accept_without_output(chunk).unwrap();
    open.tracker.reject_above(open.tracker.current());
    let Err(refused) = driver.drive() else {
        panic!("the pair page needs memory");
    };
    assert_eq!(refused.failure_fact().class(), FailureClass::Resource);
    assert!(open.completion_error().unwrap().same_occurrence(&refused));
    open.close(ExitReason::Failed);
}

// Four visits per page: one starts the row, so pages end after 3, 7, 11 and
// 12 candidates. The page holding the match completes and no later one runs.
#[test]
fn a_settled_probe_row_skips_the_rest_of_its_candidates() {
    let ends = [3, 7, 11, 12];
    for hit in (0..12).map(Some).chain([None]) {
        for miss in [Some(0), None] {
            let build = (0..12)
                .map(|row| (Some(1), if Some(row) == hit { Some(9) } else { miss }))
                .chain([(Some(2), Some(9))])
                .collect::<Vec<Row>>();
            let expected = match hit {
                Some(hit) => *ends.iter().find(|end| hit < **end).unwrap(),
                None => 12,
            } as usize;
            for kind in [JoinKind::LeftSemi, JoinKind::LeftAnti] {
                let side = JoinSide::Right;
                let mut open = OpenHashProbes::new(kind, side, ProbeResidual::LessThan, &build, 1);
                let single = open.batch(&[(Some(1), Some(5))]);
                // The next row of the same batch has a match of its own.
                let pair =
                    open.batch(&[(Some(1), Some(5)), (Some(2), Some(5)), (Some(3), Some(5))]);
                let (rows, work) = run_probe(
                    open.probes[0].as_mut(),
                    &open.runtime,
                    pages(4),
                    vec![single, pair],
                )
                .unwrap();
                assert_eq!(work[0].compared_pairs, expected, "{kind:?} {hit:?}");
                let row = |key| vec![Some(key), Some(5)];
                let semi = kind == JoinKind::LeftSemi;
                let mut kept = Vec::new();
                if hit.is_some() == semi {
                    kept.extend([row(1), row(1)]);
                }
                kept.push(if semi { row(2) } else { row(3) });
                assert_eq!(rows, kept, "{kind:?} {hit:?}");
                open.close(ExitReason::Finished);
            }
        }
    }
}

// A byte limit holds one pair back at each page end. Once its row is settled
// that pair must not reach the next row's page.
#[test]
fn a_held_pair_leaves_with_its_settled_probe_row() {
    let build = (0..12)
        .map(|_| (Some(1), Some(9)))
        .chain((0..3).map(|_| (Some(2), Some(0))))
        .collect::<Vec<Row>>();
    let bytes = WorkPages::new(ScanOutputPolicy {
        max_rows: NonZeroU32::new(64).unwrap(),
        soft_target_new_column_bytes: 2 * 2 * size_of::<i64>() as u64,
    });
    for (kind, kept) in [(JoinKind::LeftSemi, 1), (JoinKind::LeftAnti, 2)] {
        let mut open =
            OpenHashProbes::new(kind, JoinSide::Right, ProbeResidual::LessThan, &build, 1);
        let chunk = open.batch(&[(Some(1), Some(5)), (Some(2), Some(5))]);
        let (rows, work) =
            run_probe(open.probes[0].as_mut(), &open.runtime, bytes, vec![chunk]).unwrap();
        assert_eq!(rows, [vec![Some(kept), Some(5)]]);
        assert!(work[0].compared_pairs < 8, "{work:?}");
        open.close(ExitReason::Finished);
    }
}

// x < y + i64::MAX holds for y = 0 and overflows for y = 1.
#[test]
fn an_unmatched_row_reports_its_error_and_a_settled_row_skips_it() {
    let kept: Row = (Some(1), Some(5));
    for kind in [JoinKind::LeftSemi, JoinKind::LeftAnti] {
        for side in [JoinSide::Left, JoinSide::Right] {
            let run = |matching: &[Row]| {
                let build = if side == JoinSide::Left {
                    &[kept][..]
                } else {
                    matching
                };
                let mut open =
                    OpenHashProbes::new(kind, side, ProbeResidual::Overflowing, build, 1);
                let chunks = if side == JoinSide::Left {
                    matching.iter().map(|row| open.batch(&[*row])).collect()
                } else {
                    vec![open.batch(&[kept])]
                };
                let result = run_probe(open.probes[0].as_mut(), &open.runtime, pages(2), chunks);
                let matched = result.map(|(rows, _)| match side {
                    JoinSide::Left => open.marked(1)[0],
                    JoinSide::Right => rows.is_empty() == (kind == JoinKind::LeftAnti),
                });
                open.close(if matched.is_ok() {
                    ExitReason::Finished
                } else {
                    ExitReason::Failed
                });
                matched
            };
            let error = run(&[(Some(1), Some(1))]).expect_err("no TRUE settles this row");
            assert_eq!(
                error.failure_fact().class(),
                FailureClass::Data,
                "{kind:?} {side:?}"
            );
            assert!(run(&[(Some(1), Some(0)), (Some(1), Some(1))]).unwrap());
            // Without an equal key the residual is not evaluated at all.
            assert!(!run(&[(Some(2), Some(1))]).unwrap());
        }
    }
}

/// An unconditional RIGHT OUTER nested loop. Its build needs a match bitmap,
/// so finalization has shared work that must be withdrawn.
fn right_outer_program(finalizers: usize) -> Arc<LocalProgram> {
    let sources = constant_sources::Sources::new();
    let mut builder = constant_sources::FragmentBuilder::new(FragmentId::new(1), &sources);
    let types = [int64(true), int64(true)];
    let mut inputs = Vec::new();
    for _ in 0..2 {
        let node = builder.reserve_node_id().unwrap();
        let row = vec![constant_sources::i64(1), constant_sources::i64(2)];
        let columns = family_fixture::values(&mut builder, node, &types, &[row]);
        inputs.push((node, columns));
    }
    let (left, left_values) = inputs.remove(0);
    let (right, right_values) = inputs.remove(0);
    let join = builder.reserve_node_id().unwrap();
    let null_extended = left_values
        .iter()
        .map(|&of| {
            builder
                .add_value(int64(true), ValueOrigin::NullExtended { node: join, of })
                .unwrap()
        })
        .collect::<Vec<_>>();
    let output = [null_extended.clone(), right_values].concat();
    let left_properties = builder.node_output_properties(left).unwrap().clone();
    let right_properties = builder.node_output_properties(right).unwrap().clone();
    let distribution = left_properties.distribution.clone();
    builder
        .add_join(
            join,
            [left, right],
            Box::from([left_properties, right_properties]),
            output.into_boxed_slice(),
            distribution,
            NodeKind::NestLoopJoin {
                member: None,
                kind: JoinKind::RightOuter,
                distribution: NestLoopJoinDistribution::Singleton,
                predicate: None,
                null_extended: null_extended.into_boxed_slice(),
            },
        )
        .unwrap();
    let max_dop = u32::try_from(finalizers).unwrap();
    let package = family_fixture::package(builder, join, ConstantPools::empty(), max_dop);
    family_fixture::compile(package, finalizers)
}

#[test]
fn a_finalizer_exit_waits_until_its_sibling_has_withdrawn_the_shared_build() {
    let participants = JoinParticipants {
        inputs: 1,
        finalizers: NonZeroUsize::new(2).unwrap(),
        probes: 1,
        tails: 1,
    };
    let program = right_outer_program(participants.finalizers.get());
    for reason in [ExitReason::Finished, ExitReason::Canceled] {
        let runtime = RuntimeState::default().with_test_query_memory();
        let error = runtime.error_state();
        let construction =
            runtime_construction_factory(LayoutProbe::new("withdrawn build"), error.clone());
        let producers = participants.handoff_producers().unwrap().unwrap();
        let handoff = LocalExchange::new_handoff(producers, 1, 1 << 20);
        let declaration = Arc::new(
            CompiledJoinFrame::new_nested_loop(
                program.clone(),
                program.graph().root(),
                participants,
                Some(handoff.clone()),
            )
            .unwrap(),
        );
        let mut input = JoinInputSinkOperatorFactory::new(declaration.clone(), error.clone(), None)
            .create(1, 0);
        let finalizers = JoinFinalizeSourceOperatorFactory::new(declaration.clone(), error);
        let mut first = finalizers.create(2, 0);
        let mut second = finalizers.create(2, 1);
        for operator in [&mut input, &mut first, &mut second] {
            operator.set_construction_factory(construction.clone());
            operator.prepare().unwrap();
            operator.bind_runtime_state(&runtime).unwrap();
            operator.activate(&runtime).unwrap();
        }
        let mut build = TestDriver::new(input.as_mut(), &runtime);
        for chunk in frame_fixture_chunks(&program, &construction).unwrap() {
            build.input_without_output(chunk).unwrap();
        }
        build.signal_eos().unwrap();
        assert!(matches!(
            build.advance_to_boundary().unwrap().next,
            NextStep::Finished
        ));

        // The first notification after the inputs announces the shared build.
        let frame = declaration.prepared().unwrap();
        let changed = frame.completion.observable();
        let sealed = changed.generation();
        let mut driver = TestDriver::new(first.as_mut(), &runtime);
        while changed.generation() == sealed {
            assert!(matches!(driver.drive().unwrap().next, NextStep::Runnable));
        }
        handoff.close_consumer(0);

        // Withdrawing the bitmap notifies before the build counts as retired.
        // Holding that notification keeps the sibling inside its local work.
        let (entered, reached) = mpsc::channel();
        let (resume, held) = mpsc::channel::<()>();
        let once = Mutex::new(Some((entered, held)));
        let _hold = changed.subscribe(Arc::new(move || {
            let taken = once.lock().unwrap().take();
            if let Some((entered, held)) = taken {
                entered.send(()).unwrap();
                let _ = held.recv();
            }
        }));
        let probe = ExitProbe::new();
        std::thread::scope(|scope| {
            let sibling = scope.spawn(|| first.begin_exit(reason));
            reached.recv_timeout(Duration::from_secs(10)).unwrap();
            second.begin_exit(reason).unwrap();
            assert!(probe.poll(second.as_mut()).is_pending(), "{reason:?}");
            assert_eq!(probe.wakes(), 0);
            drop(resume);
            sibling.join().unwrap().unwrap();
        });
        assert!(probe.wakes() > 0, "{reason:?}");
        assert!(matches!(
            probe.poll(second.as_mut()),
            std::task::Poll::Ready(Ok(()))
        ));
        assert!(ExitProbe::new().poll(first.as_mut()).is_ready());
        frame.completion.check().unwrap();
        assert!(frame.completion.published().unwrap().is_none());
        assert!(runtime.error().is_none());
    }
}
