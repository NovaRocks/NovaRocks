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

//! Observe compiled probe continuation and the original tail handoff through private frame state.

use super::super::super::join_tests::{
    LEFT_ROWS, Overflow, RIGHT_ROWS, Row, Rows, SINGLE, Spec, compile, oracle, overflow_plan,
    packages,
    phased::{bind, declaration, finalize, input},
    single_plan, single_plan_with_dop, sorted,
};
use crate::exec::{
    chunk::Chunk,
    operators::{
        aggregate_fixture::runtime_construction_factory,
        family_fixture::int64_rows,
        hashjoin::{
            JoinParticipants,
            compiled_hash_join::{
                CompiledHashJoinPlan, CompiledJoinFrame, JoinFinalizeSourceOperatorFactory,
                JoinInputSinkOperatorFactory, JoinProbeOperatorFactory,
            },
        },
    },
    pipeline::{
        driver_step::{DriverStep, DriverTurn, WorkPages},
        input::RawInput,
        operator::{ExitReason, Operator},
        operator_exit::test_support::{ExitProbe, exit_now},
        operator_factory::OperatorFactory,
        step::{InputResult, NextStep},
        test_driver::TestDriver,
    },
};
#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use crate::runtime::runtime_state::RuntimeState;
use novarocks_connector_api::connector::{ENGINE_OUTPUT_POLICY, ScanOutputPolicy};
use novarocks_local_program::{NestedLoopJoinType, ProgramNodeKind};
use novarocks_physical_plan::JoinKind;
use novarocks_value_arrays::decode::ValueConversionContext;
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::task::Poll;

fn drive_probe_input(
    probe: &mut dyn Operator,
    runtime: &RuntimeState,
    turn: &mut DriverTurn,
    input: Option<Chunk>,
    mut observe: impl FnMut(usize, &Rows, &NextStep),
) -> Rows {
    let error = runtime.error_state();
    let mut conversions = ValueConversionContext::default();
    let finishing = input.is_none();
    let mut ctx = DriverStep::new(&error, turn, &mut conversions);
    if let Some(chunk) = input {
        let InputResult::Accepted(accepted) = probe.try_push(&mut ctx, RawInput::for_test(chunk))
        else {
            panic!("published build must admit the original probe batch");
        };
        let accepted = accepted.unwrap();
        assert!(accepted.output.is_none());
        assert!(matches!(accepted.next, NextStep::Runnable));
    } else {
        probe.finish(&mut ctx).unwrap();
    }

    let mut output = Vec::new();
    // The existing TestDriver uses this guard for finite synchronous work.
    for _ in 0..100_000 {
        let mut ctx = DriverStep::new(&error, turn, &mut conversions);
        let step = probe.drive(&mut ctx).unwrap();
        let rows = int64_rows(step.output.as_slice());
        observe(ctx.step_work().visits(), &rows, &step.next);
        output.extend(rows);
        match step.next {
            NextStep::Runnable => {}
            NextStep::NeedInput if !finishing => return sorted(output),
            NextStep::Finished if finishing => return sorted(output),
            next => panic!("unexpected probe boundary: {next:?}"),
        }
    }
    panic!("finite nested-loop probe did not reach its boundary");
}

#[test]
fn inner_nested_loop_resumes_with_and_without_matches() {
    for limit in [4, 16] {
        let mut lengths = Vec::new();
        // The first field identifies each physical row; the residual compares x < y.
        let probes = [
            (Some(101), Some(10)),
            (Some(102), Some(0)),
            (Some(103), Some(20)),
        ];
        let builds = [
            (Some(201), Some(1)),
            (Some(202), Some(2)),
            (Some(203), Some(3)),
            (Some(204), Some(4)),
            (Some(205), Some(11)),
            (Some(206), Some(21)),
        ];
        let plan = single_plan(Spec::nested(JoinKind::Inner, true), &probes, &builds);
        let program = compile(packages(&plan).remove(&SINGLE).unwrap(), 1, true);
        let graph = program.graph();
        assert!(matches!(
            graph.nodes()[graph.root().index()].kind(),
            ProgramNodeKind::NestedLoopJoin {
                join_type: NestedLoopJoinType::Inner,
                ..
            }
        ));
        let frame = declaration(
            &program,
            JoinParticipants {
                inputs: 1,
                finalizers: NonZeroUsize::MIN,
                probes: 1,
                tails: 0,
            },
        );
        let runtime = RuntimeState::default().with_test_query_memory();
        let error = runtime.error_state();
        let tracker = LayoutProbe::new("nested-loop candidate pages");
        let construction = runtime_construction_factory(tracker.clone(), error.clone());
        let mut build =
            JoinInputSinkOperatorFactory::new(frame.clone(), error.clone(), None).create(1, 0);
        let mut finalizer =
            JoinFinalizeSourceOperatorFactory::new(frame.clone(), error.clone()).create(1, 0);
        let mut probe = JoinProbeOperatorFactory::new(frame, error).create(1, 0);
        for operator in [&mut build, &mut finalizer, &mut probe] {
            bind(operator.as_mut(), &runtime, &tracker, &construction);
        }
        let mut build_driver = TestDriver::new(build.as_mut(), &runtime);
        for batch in [&builds[..4], &builds[4..]] {
            build_driver
                .input_without_output(input(&program, &construction, false, batch))
                .unwrap();
        }
        build_driver.signal_eos().unwrap();
        assert!(matches!(
            build_driver.advance_to_boundary().unwrap().next,
            NextStep::Finished
        ));
        finalize(std::slice::from_mut(&mut finalizer), &runtime);

        let pages = WorkPages::new(ScanOutputPolicy {
            max_rows: NonZeroU32::new(limit).unwrap(),
            ..ENGINE_OUTPUT_POLICY
        });
        let mut turn = DriverTurn::with_pages(NonZeroU64::MIN, pages);
        let expected = [
            [101, 10, 205, 11],
            [101, 10, 206, 21],
            [102, 0, 201, 1],
            [102, 0, 202, 2],
            [102, 0, 203, 3],
            [102, 0, 204, 4],
            [102, 0, 205, 11],
            [102, 0, 206, 21],
            [103, 20, 206, 21],
        ]
        .map(|row| row.map(Some).to_vec());

        let mut saw_unmatched_page = false;
        let first = drive_probe_input(
            probe.as_mut(),
            &runtime,
            &mut turn,
            Some(input(&program, &construction, true, &probes[..1])),
            |visits, rows, next| {
                if !rows.is_empty() {
                    lengths.push(rows.len());
                }
                if limit == 4 && !saw_unmatched_page && visits != 0 {
                    assert_eq!(visits, pages.rows());
                    assert!(rows.is_empty());
                    assert!(matches!(next, NextStep::Runnable));
                    saw_unmatched_page = true;
                }
            },
        );
        assert!(
            limit != 4 || saw_unmatched_page,
            "the first candidate page must exhaust its budget before a match"
        );
        if limit == 4 {
            assert_eq!(first.as_slice(), &expected[..2]);
        } else {
            assert!(first.is_empty());
        }

        let mut yielded_matches = false;
        let mut resumed_matches = false;
        let second = drive_probe_input(
            probe.as_mut(),
            &runtime,
            &mut turn,
            Some(input(&program, &construction, true, &probes[1..])),
            |_, rows, next| {
                if !rows.is_empty() {
                    lengths.push(rows.len());
                }
                if rows.iter().any(|row| row[0] == Some(102)) {
                    resumed_matches |= yielded_matches;
                    yielded_matches |= matches!(next, NextStep::Runnable);
                }
            },
        );
        assert!(
            limit != 4 || resumed_matches,
            "the same probe row must emit matches before and after a yield"
        );
        let terminal =
            drive_probe_input(probe.as_mut(), &runtime, &mut turn, None, |_, rows, _| {
                if !rows.is_empty() {
                    lengths.push(rows.len());
                }
            });
        assert_eq!(
            lengths,
            if limit == 4 {
                vec![2, 3, 3, 1]
            } else {
                vec![9]
            }
        );
        assert_eq!(sorted([first, second, terminal].concat()), expected);
        for operator in [&mut build, &mut finalizer, &mut probe] {
            exit_now(operator.as_mut(), ExitReason::Finished).unwrap();
        }
        assert!(runtime.error().is_none());
    }
}

#[test]
fn b3_independent_t_sources_wait_for_q_and_last_page_handoff_with_partial_consumer_close() {
    use crate::exec::operators::{
        LocalExchangeSinkOperatorFactory, LocalExchangeSourceOperatorFactory,
        hashjoin::compiled_hash_join::JoinTailSourceOperatorFactory, local_exchange::LocalExchange,
    };
    for kind in [
        novarocks_local_program::JoinType::RightOuter,
        novarocks_local_program::JoinType::FullOuter,
    ] {
        let physical = if kind == novarocks_local_program::JoinType::RightOuter {
            JoinKind::RightOuter
        } else {
            JoinKind::FullOuter
        };
        let mut packages = packages(&single_plan(
            Spec::hash(physical, true),
            &LEFT_ROWS,
            &RIGHT_ROWS,
        ));
        let program = compile(packages.remove(&SINGLE).unwrap(), 1, true);
        let plan =
            Arc::new(CompiledHashJoinPlan::try_new(&program, program.graph().root()).unwrap());
        let handoff = LocalExchange::new_handoff(6, 2, 1);
        let declaration = Arc::new(CompiledJoinFrame::new(
            program.clone(),
            plan,
            JoinParticipants {
                inputs: 2,
                finalizers: NonZeroUsize::new(2).unwrap(),
                probes: 4,
                tails: 2,
            },
            Some(handoff.clone()),
        ));
        let runtime = RuntimeState::default().with_test_query_memory();
        let error = runtime.error_state();
        let tracker = LayoutProbe::new("B3 actual Q T handoff fixture");
        let construction = runtime_construction_factory(tracker.clone(), error.clone());
        let e = JoinInputSinkOperatorFactory::new(declaration.clone(), error.clone(), None);
        let f = JoinFinalizeSourceOperatorFactory::new(declaration.clone(), error.clone());
        let q = JoinProbeOperatorFactory::new(declaration.clone(), error.clone());
        let t = JoinTailSourceOperatorFactory::new(declaration.clone(), error.clone());
        let mut inputs: Vec<_> = (0..2).map(|id| e.create(2, id)).collect();
        let mut finalizers: Vec<_> = (0..2).map(|id| f.create(2, id)).collect();
        let mut probes: Vec<_> = (0..4).map(|id| q.create(4, id)).collect();
        let mut tails: Vec<_> = (0..2).map(|id| t.create(2, id)).collect();
        let sink = LocalExchangeSinkOperatorFactory::new(0, handoff.clone());
        let mut sinks: Vec<_> = (0..6).map(|id| sink.create(6, id)).collect();
        let consumer = LocalExchangeSourceOperatorFactory::new(0, 1, handoff.clone());
        let mut consumers: Vec<_> = (0..2).map(|id| consumer.create(2, id)).collect();
        for op in inputs
            .iter_mut()
            .chain(finalizers.iter_mut())
            .chain(probes.iter_mut())
            .chain(tails.iter_mut())
            .chain(sinks.iter_mut())
            .chain(consumers.iter_mut())
        {
            bind(op.as_mut(), &runtime, &tracker, &construction);
        }
        exit_now(consumers[0].as_mut(), ExitReason::DemandEnded).unwrap();
        assert!(!handoff.all_consumers_closed());
        for (id, rows) in [&RIGHT_ROWS[..4], &RIGHT_ROWS[4..]].into_iter().enumerate() {
            let mut driver = TestDriver::new(inputs[id].as_mut(), &runtime);
            driver
                .input_without_output(input(&program, &construction, false, rows))
                .unwrap();
            driver.signal_eos().unwrap();
            driver.advance_to_boundary().unwrap();
        }
        finalize(&mut finalizers, &runtime);
        let mut output = Vec::new();
        for (id, op) in probes.iter_mut().enumerate() {
            let mut driver = TestDriver::new(op.as_mut(), &runtime);
            let range = [0..3, 3..5, 5..6, 6..9][id].clone();
            let pages = driver
                .input_and_collect(input(&program, &construction, true, &LEFT_ROWS[range]))
                .unwrap();
            assert!(pages.is_empty());
            driver.signal_eos().unwrap();
            loop {
                let step = driver.advance_to_boundary().unwrap();
                if let Some(page) = step.output {
                    assert!(matches!(step.next, NextStep::Runnable));
                    if id == 3 {
                        // The previous FULL probe filled the Handoff. This
                        // page is still on the last Q's edge.
                        let blocked = physical == JoinKind::FullOuter;
                        assert_eq!(handoff.need_input(), !blocked);
                        let mut tail = TestDriver::new(tails[0].as_mut(), &runtime);
                        let pending = tail.advance_to_boundary().unwrap();
                        assert!(matches!(pending.next, NextStep::Wait(_)));
                        assert!(pending.output.is_none());
                        if blocked {
                            output.push(
                                TestDriver::new(consumers[1].as_mut(), &runtime)
                                    .advance_to_boundary()
                                    .unwrap()
                                    .output
                                    .unwrap(),
                            );
                        }
                    }
                    TestDriver::new(sinks[id].as_mut(), &runtime)
                        .input_without_output(page)
                        .unwrap();
                    assert!(!handoff.need_input());
                    if id != 2 || physical != JoinKind::FullOuter {
                        output.push(
                            TestDriver::new(consumers[1].as_mut(), &runtime)
                                .advance_to_boundary()
                                .unwrap()
                                .output
                                .expect("probe output"),
                        );
                    }
                }
                if matches!(step.next, NextStep::Finished) {
                    break;
                }
            }
            if id < 3 {
                let mut sink = TestDriver::new(sinks[id].as_mut(), &runtime);
                sink.signal_eos().unwrap();
                sink.advance_to_boundary().unwrap();
            }
        }
        let mut conversions = ValueConversionContext::default();
        let mut sink = TestDriver::new(sinks[3].as_mut(), &runtime);
        sink.signal_eos().unwrap();
        sink.advance_to_boundary().unwrap();
        // Allow the retained interval and its result construction to coexist.
        // The fixture still refuses scratch for a full R3 pair page.
        let full_page_bytes =
            WorkPages::ENGINE.rows() * size_of::<crate::exec::operators::hashjoin::JoinPairRow>();
        let headroom = i64::try_from(full_page_bytes / 4).unwrap();
        tracker.reject_above(tracker.current() + headroom);
        let mut done = [false; 2];
        let mut last_page_checked = false;
        for _ in 0..10_000 {
            for i in 0..2 {
                if done[i] {
                    continue;
                }
                let mut turn = DriverTurn::new(NonZeroU64::MIN);
                let step = tails[i]
                    .drive(&mut DriverStep::new(&error, &mut turn, &mut conversions))
                    .unwrap();
                if let Some(page) = step.output {
                    assert!(
                        matches!(step.next, NextStep::Runnable),
                        "last page cannot publish EOS"
                    );
                    if !last_page_checked {
                        let other = 1 - i;
                        let mut turn = DriverTurn::new(NonZeroU64::MIN);
                        let before_transfer = tails[other]
                            .drive(&mut DriverStep::new(&error, &mut turn, &mut conversions))
                            .unwrap();
                        assert!(before_transfer.output.is_none());
                        assert!(matches!(before_transfer.next, NextStep::Wait(_)));
                        last_page_checked = true;
                    }
                    TestDriver::new(sinks[4 + i].as_mut(), &runtime)
                        .input_without_output(page)
                        .unwrap();
                    assert!(!handoff.need_input());
                    let received = TestDriver::new(consumers[1].as_mut(), &runtime)
                        .advance_to_boundary()
                        .unwrap();
                    output.push(received.output.expect("actual handoff retains tail output"));
                    assert!(handoff.need_input());
                }
                if matches!(step.next, NextStep::Finished) {
                    done[i] = true;
                    let mut sink = TestDriver::new(sinks[4 + i].as_mut(), &runtime);
                    sink.signal_eos().unwrap();
                    sink.advance_to_boundary().unwrap();
                }
            }
            if done.iter().all(|d| *d) {
                break;
            }
        }
        assert!(done.iter().all(|d| *d));
        assert!(last_page_checked);
        assert_eq!(handoff.remaining_producers(), 0);
        assert_eq!(
            sorted(int64_rows(&output)),
            sorted(oracle(Spec::hash(physical, true), &LEFT_ROWS, &RIGHT_ROWS))
        );
        assert!(matches!(
            TestDriver::new(consumers[1].as_mut(), &runtime)
                .advance_to_boundary()
                .unwrap()
                .next,
            NextStep::Finished
        ));
        for op in inputs
            .iter_mut()
            .chain(finalizers.iter_mut())
            .chain(probes.iter_mut())
            .chain(tails.iter_mut())
            .chain(sinks.iter_mut())
            .chain(consumers[1..].iter_mut())
        {
            exit_now(op.as_mut(), ExitReason::Finished).unwrap();
        }
        assert!(runtime.error().is_none());
    }
}

#[test]
fn join_tail_drains_the_held_range_before_another_driver_claims_fresh_rows() {
    use crate::exec::operators::{
        LocalExchangeSinkOperatorFactory, LocalExchangeSourceOperatorFactory,
        hashjoin::compiled_hash_join::JoinTailSourceOperatorFactory, local_exchange::LocalExchange,
    };
    use crate::exec::pipeline::{shape::SourceDrain, step::StepResult};

    let build_rows: Vec<Row> = (0..2048)
        .map(|row| (Some(i64::from(row)), Some(-i64::from(row))))
        .collect();
    let spec = Spec::hash(JoinKind::RightOuter, true);
    let mut packages = packages(&single_plan(spec, &[], &RIGHT_ROWS[..1]));
    let program = compile(packages.remove(&SINGLE).unwrap(), 1, true);
    let handoff = LocalExchange::new_handoff(3, 1, 1);
    let declaration = Arc::new(CompiledJoinFrame::new(
        program.clone(),
        Arc::new(CompiledHashJoinPlan::try_new(&program, program.graph().root()).unwrap()),
        JoinParticipants {
            inputs: 1,
            finalizers: NonZeroUsize::MIN,
            probes: 1,
            tails: 2,
        },
        Some(handoff.clone()),
    ));
    let runtime = RuntimeState::default().with_test_query_memory();
    let error = runtime.error_state();
    let tracker = LayoutProbe::new("Join tail drain range fixture");
    let construction = runtime_construction_factory(tracker.clone(), error.clone());
    let mut build =
        JoinInputSinkOperatorFactory::new(declaration.clone(), error.clone(), None).create(1, 0);
    let mut finalizers =
        [JoinFinalizeSourceOperatorFactory::new(declaration.clone(), error.clone()).create(1, 0)];
    let mut probe = JoinProbeOperatorFactory::new(declaration.clone(), error.clone()).create(1, 0);
    let factory = JoinTailSourceOperatorFactory::new(declaration.clone(), error.clone());
    let mut tails = [factory.create(2, 0), factory.create(2, 1)];
    let sink = LocalExchangeSinkOperatorFactory::new(0, handoff.clone());
    let mut sinks = [sink.create(3, 0), sink.create(3, 1), sink.create(3, 2)];
    let mut consumer = LocalExchangeSourceOperatorFactory::new(0, 1, handoff.clone()).create(1, 0);
    for operator in [&mut build, &mut finalizers[0], &mut probe]
        .into_iter()
        .chain(tails.iter_mut())
        .chain(sinks.iter_mut())
        .chain(std::iter::once(&mut consumer))
    {
        bind(operator.as_mut(), &runtime, &tracker, &construction);
    }

    let mut input_driver = TestDriver::new(build.as_mut(), &runtime);
    input_driver
        .input_without_output(input(&program, &construction, false, &build_rows))
        .unwrap();
    input_driver.signal_eos().unwrap();
    assert!(matches!(
        input_driver.advance_to_boundary().unwrap().next,
        NextStep::Finished
    ));
    finalize(&mut finalizers, &runtime);
    let mut probe_driver = TestDriver::new(probe.as_mut(), &runtime);
    probe_driver.signal_eos().unwrap();
    assert!(matches!(
        probe_driver.advance_to_boundary().unwrap().next,
        NextStep::Finished
    ));

    let pages = WorkPages::new(ScanOutputPolicy {
        max_rows: NonZeroU32::new(512).unwrap(),
        ..ENGINE_OUTPUT_POLICY
    });
    let drive = |tail: &mut dyn Operator, draining| -> StepResult {
        let mut turn = DriverTurn::with_pages(NonZeroU64::MIN, pages);
        let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
        tail.drive(
            &mut DriverStep::new(&error, &mut turn, &mut conversions).with_source_drain(draining),
        )
        .unwrap()
    };
    let frame = declaration.prepared().unwrap();
    let ranges_changed = frame.completion.observable();
    let mut output = Vec::new();
    let mut deliver = |tail: usize, page| {
        TestDriver::new(sinks[1 + tail].as_mut(), &runtime)
            .input_without_output(page)
            .unwrap();
        assert!(!handoff.need_input());
        output.push(
            TestDriver::new(consumer.as_mut(), &runtime)
                .advance_to_boundary()
                .unwrap()
                .output
                .expect("the original handoff delivered the page"),
        );
    };
    let generation = ranges_changed.generation();
    let first = drive(tails[0].as_mut(), false);
    deliver(0, first.output.expect("the first driver owns a range"));
    assert!(matches!(first.next, NextStep::Runnable));
    assert_eq!(
        ranges_changed.generation(),
        generation,
        "producing the last page alone does not settle the range"
    );
    assert!(matches!(
        tails[0].source_drain().unwrap(),
        Some(SourceDrain::Settle)
    ));
    let settled = drive(tails[0].as_mut(), true);
    assert!(settled.output.is_none());
    assert_eq!(ranges_changed.generation(), generation + 1);
    assert!(matches!(
        tails[0].source_drain().unwrap(),
        Some(SourceDrain::Intake)
    ));
    let gated = drive(tails[0].as_mut(), true);
    assert!(gated.output.is_none());
    assert_eq!(ranges_changed.generation(), generation + 1);

    let sibling = drive(tails[1].as_mut(), false);
    deliver(
        1,
        sibling
            .output
            .expect("the sibling can claim the next range"),
    );
    let resumed = drive(tails[0].as_mut(), false);
    deliver(
        0,
        resumed
            .output
            .expect("the first driver can claim after the gate opens"),
    );

    let mut finished = [false; 2];
    for _ in 0..16 {
        for (id, (tail, done)) in tails.iter_mut().zip(&mut finished).enumerate() {
            if *done {
                continue;
            }
            let step = drive(tail.as_mut(), false);
            if let Some(page) = step.output {
                deliver(id, page);
            }
            *done = matches!(step.next, NextStep::Finished);
        }
        if finished.iter().all(|done| *done) {
            break;
        }
    }
    assert_eq!(finished, [true; 2]);
    assert!(frame.tails_drained().unwrap());
    for sink in &mut sinks {
        let mut driver = TestDriver::new(sink.as_mut(), &runtime);
        driver.signal_eos().unwrap();
        driver.advance_to_boundary().unwrap();
    }
    assert_eq!(handoff.remaining_producers(), 0);
    assert!(matches!(
        TestDriver::new(consumer.as_mut(), &runtime)
            .advance_to_boundary()
            .unwrap()
            .next,
        NextStep::Finished
    ));
    assert_eq!(
        sorted(int64_rows(&output)),
        sorted(oracle(spec, &[], &build_rows))
    );
    for operator in [&mut build, &mut finalizers[0], &mut probe]
        .into_iter()
        .chain(tails.iter_mut())
        .chain(sinks.iter_mut())
        .chain(std::iter::once(&mut consumer))
    {
        exit_now(operator.as_mut(), ExitReason::Finished).unwrap();
    }
    assert!(runtime.error().is_none());
}

#[test]
fn b3_phased_e2_f2_q4_preserves_compiled_hash_and_nl_multisets() {
    let specs = [
        Spec::hash(JoinKind::Inner, false),
        Spec::hash(JoinKind::Inner, true),
        Spec::hash(JoinKind::LeftOuter, true),
        Spec::hash(JoinKind::LeftSemi, false),
        Spec::hash(JoinKind::LeftAnti, false),
        Spec::hash(JoinKind::LeftSemi, true),
        Spec::hash(JoinKind::LeftAnti, true),
        Spec::hash(JoinKind::NullAwareLeftAnti, false),
        Spec::nested(JoinKind::Inner, true),
        Spec::nested(JoinKind::LeftOuter, true),
        Spec::nested(JoinKind::LeftSemi, true),
        Spec::nested(JoinKind::LeftAnti, true),
    ];
    for spec in specs {
        let mut packages = packages(&single_plan_with_dop(spec, &LEFT_ROWS, &RIGHT_ROWS, 4));
        let program = compile(packages.remove(&SINGLE).unwrap(), 4, true);
        let declaration = declaration(
            &program,
            JoinParticipants {
                inputs: 2,
                finalizers: NonZeroUsize::new(2).unwrap(),
                probes: 4,
                tails: 0,
            },
        );
        let runtime = RuntimeState::default().with_test_query_memory();
        let error = runtime.error_state();
        let tracker = LayoutProbe::new("B3 actual phased probe fixture");
        let construction = runtime_construction_factory(tracker.clone(), error.clone());
        let e = JoinInputSinkOperatorFactory::new(declaration.clone(), error.clone(), None);
        let f = JoinFinalizeSourceOperatorFactory::new(declaration.clone(), error.clone());
        let q = JoinProbeOperatorFactory::new(declaration.clone(), error.clone());
        assert!(q.bind_pipeline_dop(3).is_err());
        let mut inputs: Vec<_> = (0..2).map(|id| e.create(2, id)).collect();
        let mut finalizers: Vec<_> = (0..2).map(|id| f.create(2, id)).collect();
        let mut probes: Vec<_> = (0..4).map(|id| q.create(4, id)).collect();
        for op in inputs
            .iter_mut()
            .chain(finalizers.iter_mut())
            .chain(probes.iter_mut())
        {
            bind(op.as_mut(), &runtime, &tracker, &construction);
        }
        for (id, rows) in [&RIGHT_ROWS[..4], &RIGHT_ROWS[4..]].into_iter().enumerate() {
            let mut driver = TestDriver::new(inputs[id].as_mut(), &runtime);
            driver
                .input_without_output(input(&program, &construction, false, rows))
                .unwrap();
            driver.signal_eos().unwrap();
            assert!(matches!(
                driver.advance_to_boundary().unwrap().next,
                NextStep::Finished
            ));
        }
        finalize(&mut finalizers, &runtime);
        let mut output = Vec::new();
        for (id, op) in probes.iter_mut().enumerate() {
            let mut driver = TestDriver::new(op.as_mut(), &runtime);
            let start = (id * 3).min(LEFT_ROWS.len());
            let end = (start + 3).min(LEFT_ROWS.len());
            if start < end {
                driver
                    .accept_without_output(input(
                        &program,
                        &construction,
                        true,
                        &LEFT_ROWS[start..end],
                    ))
                    .unwrap();
                loop {
                    let step = driver.advance_to_boundary().unwrap();
                    if let Some(page) = step.output {
                        output.push(page);
                    }
                    if matches!(step.next, NextStep::NeedInput) {
                        break;
                    }
                }
            }
            driver.signal_eos().unwrap();
            output.extend(driver.collect_until_finished().unwrap());
        }
        assert_eq!(
            sorted(int64_rows(&output)),
            sorted(oracle(spec, &LEFT_ROWS, &RIGHT_ROWS)),
            "{spec:?}"
        );
        for op in inputs
            .iter_mut()
            .chain(finalizers.iter_mut())
            .chain(probes.iter_mut())
        {
            exit_now(op.as_mut(), ExitReason::Finished).unwrap();
        }
        assert!(runtime.error().is_none());
    }
}

#[test]
fn finite_probe_demand_stops_before_an_unrequested_residual_error() {
    use crate::runtime::task::ExecutionFailureCause;
    // MAX + (-MAX) is zero, less than 1 but not 0. The third
    // pair overflows MAX + 1. Only the first pair passes the predicate.
    for (limit, withdraw) in [(4, true), (4, false), (8, false)] {
        let program = compile(
            packages(&overflow_plan(Overflow::Residual))
                .remove(&SINGLE)
                .unwrap(),
            1,
            true,
        );
        let frame = declaration(
            &program,
            JoinParticipants {
                inputs: 1,
                finalizers: NonZeroUsize::MIN,
                probes: 1,
                tails: 0,
            },
        );
        let runtime = RuntimeState::default().with_test_query_memory();
        let error = runtime.error_state();
        let tracker = LayoutProbe::new("residual demand");
        let construction = runtime_construction_factory(tracker.clone(), error.clone());
        let mut build =
            JoinInputSinkOperatorFactory::new(frame.clone(), error.clone(), None).create(1, 0);
        let mut finalizer =
            JoinFinalizeSourceOperatorFactory::new(frame.clone(), error.clone()).create(1, 0);
        let mut probe = JoinProbeOperatorFactory::new(frame, error.clone())
            .with_prompt(true)
            .create(1, 0);
        for operator in [&mut build, &mut finalizer, &mut probe] {
            bind(operator.as_mut(), &runtime, &tracker, &construction);
        }
        let mut driver = TestDriver::new(build.as_mut(), &runtime);
        driver
            .input_without_output(input(
                &program,
                &construction,
                false,
                &[(Some(1), Some(1)), (Some(1), Some(0)), (Some(2), Some(1))],
            ))
            .unwrap();
        driver.signal_eos().unwrap();
        assert!(driver.collect_until_finished().unwrap().is_empty());
        finalize(std::slice::from_mut(&mut finalizer), &runtime);
        let pages = WorkPages::new(ScanOutputPolicy {
            max_rows: NonZeroU32::new(limit).unwrap(),
            ..ENGINE_OUTPUT_POLICY
        });
        let mut probe_driver = TestDriver::with_pages(probe.as_mut(), error, pages);
        probe_driver
            .accept_without_output(input(
                &program,
                &construction,
                true,
                &[(Some(1), Some(-i64::MAX)), (Some(2), Some(1))],
            ))
            .unwrap();
        if limit == 4 {
            let page = probe_driver.advance_to_boundary().unwrap();
            assert!(matches!(page.next, NextStep::Runnable));
            assert_eq!(
                int64_rows(page.output.as_slice()),
                [vec![Some(1), Some(-i64::MAX), Some(1), Some(1)]]
            );
        }
        if withdraw {
            exit_now(probe.as_mut(), ExitReason::DemandEnded).unwrap();
            assert!(runtime.error().is_none());
        } else {
            let failure = probe_driver
                .advance_to_boundary()
                .expect_err("residual failure before any further output");
            let ExecutionFailureCause::RequiredRow(required) = failure.cause() else {
                panic!("{failure:?}")
            };
            assert_eq!(required.batch_row(), if limit == 4 { 0 } else { 2 });
            assert!(required.error().message().contains("Arithmetic overflow"));
            // The failed driver already began this exit.
            assert_eq!(ExitProbe::new().poll(probe.as_mut()), Poll::Ready(Ok(())));
        }
        let reason = if withdraw {
            ExitReason::Finished
        } else {
            ExitReason::Failed
        };
        for operator in [&mut build, &mut finalizer] {
            exit_now(operator.as_mut(), reason).unwrap();
        }
    }
}

#[test]
fn hash_probe_resumes_the_pair_already_visited_beyond_its_byte_prefix() {
    let probes = [(Some(7), Some(11))];
    let builds = [1, 2, 3, 4, 5].map(|value| (Some(7), Some(value)));
    let plan = single_plan(Spec::hash(JoinKind::Inner, false), &probes, &builds);
    let program = compile(packages(&plan).remove(&SINGLE).unwrap(), 1, true);
    let frame = declaration(
        &program,
        JoinParticipants {
            inputs: 1,
            finalizers: NonZeroUsize::MIN,
            probes: 1,
            tails: 0,
        },
    );
    let runtime = RuntimeState::default().with_test_query_memory();
    let error = runtime.error_state();
    let tracker = LayoutProbe::new("join byte prefix");
    let construction = runtime_construction_factory(tracker.clone(), error.clone());
    let mut build =
        JoinInputSinkOperatorFactory::new(frame.clone(), error.clone(), None).create(1, 0);
    let mut finalizer =
        JoinFinalizeSourceOperatorFactory::new(frame.clone(), error.clone()).create(1, 0);
    let mut probe = JoinProbeOperatorFactory::new(frame, error.clone())
        .with_prompt(true)
        .create(1, 0);
    for operator in [&mut build, &mut finalizer, &mut probe] {
        bind(operator.as_mut(), &runtime, &tracker, &construction);
    }
    let mut driver = TestDriver::new(build.as_mut(), &runtime);

    driver
        .input_without_output(input(&program, &construction, false, &builds))
        .unwrap();
    driver.signal_eos().unwrap();
    assert!(matches!(
        driver.advance_to_boundary().unwrap().next,
        NextStep::Finished
    ));
    finalize(std::slice::from_mut(&mut finalizer), &runtime);
    // Four BIGINTs per match. Two pairs fit. The third visit has already
    // advanced the CSR iterator, so the following step must use its saved pair.
    let pages = WorkPages::new(ScanOutputPolicy {
        max_rows: NonZeroU32::new(16).unwrap(),
        soft_target_new_column_bytes: 64,
    });
    let mut turn = DriverTurn::with_pages(NonZeroU64::MIN, pages);
    let mut lengths = Vec::new();
    let rows = drive_probe_input(
        probe.as_mut(),
        &runtime,
        &mut turn,
        Some(input(&program, &construction, true, &probes)),
        |visits, rows, _| {
            if !rows.is_empty() {
                if lengths.is_empty() {
                    assert_eq!(visits, 4);
                }
                lengths.push(rows.len());
            }
        },
    );
    assert_eq!(lengths, [2, 2, 1]);
    assert_eq!(
        rows,
        (1..=5)
            .map(|v| vec![Some(7), Some(11), Some(7), Some(v)])
            .collect::<Vec<_>>()
    );
    assert!(drive_probe_input(probe.as_mut(), &runtime, &mut turn, None, |_, _, _| {}).is_empty());
    for operator in [&mut build, &mut finalizer, &mut probe] {
        exit_now(operator.as_mut(), ExitReason::Finished).unwrap();
    }
    drop((build, finalizer, probe, construction));
    assert_eq!(tracker.current(), 0);
}
