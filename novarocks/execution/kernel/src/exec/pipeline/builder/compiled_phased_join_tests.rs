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

//! Actual E/F/Q components over packages compiled by the original compiler.
//! Literal inputs here do not claim whole Values-plan execution.
use super::*;
use crate::exec::{
    operators::hashjoin::{
        JoinParticipants,
        compiled_hash_join::{
            CompiledHashJoinPlan, CompiledJoinFinalizeSourceFactory, CompiledJoinFrame,
            CompiledJoinInputSinkFactory, CompiledJoinProbeProcessorFactory,
        },
    },
    pipeline::{
        driver_step::{DriverStep, DriverTurn, WorkPages},
        input::RawInput,
        operator::{ConstructionFailure, InputConstructionFactory, Operator},
        operator_factory::OperatorFactory,
        shape::ControlStep,
        step::{InputResult, NextStep},
    },
};
use crate::runtime::{mem_tracker::MemTracker, runtime_state::RuntimeState};
use novarocks_connector_api::connector::{ENGINE_OUTPUT_POLICY, ScanOutputPolicy};
use std::num::{NonZeroU32, NonZeroU64};

pub(in super::super) fn input(
    program: &LocalProgram,
    factory: &Arc<dyn InputConstructionFactory>,
    probe: bool,
    rows: &[Row],
) -> crate::exec::chunk::Chunk {
    let layout = program
        .graph()
        .nodes()
        .iter()
        .find_map(|node| match node.kind() {
            ProgramNodeKind::Join {
                left_layout,
                right_layout,
                ..
            }
            | ProgramNodeKind::NestedLoopJoin {
                left_layout,
                right_layout,
                ..
            } => Some(if probe { left_layout } else { right_layout }),
            _ => None,
        })
        .unwrap();
    let schema = factory.create_compiled_chunk_schema(layout).unwrap();
    let owner = factory.begin_typed_construction(&schema).unwrap();
    let columns: Vec<arrow::array::ArrayRef> = vec![
        Arc::new(arrow::array::Int64Array::from(
            rows.iter().map(|r| r.0).collect::<Vec<_>>(),
        )),
        Arc::new(arrow::array::Int64Array::from(
            rows.iter().map(|r| r.1).collect::<Vec<_>>(),
        )),
    ];
    crate::exec::chunk::Chunk::try_new_typed_with_columns_owned_observed::<ConstructionFailure, _>(
        schema,
        columns,
        rows.len(),
        owner.storage_lifetime(),
        |step| owner.observe(0, &[], step),
    )
    .unwrap()
}
pub(in super::super) fn bind(
    operator: &mut dyn Operator,
    runtime: &RuntimeState,
    tracker: &Arc<MemTracker>,
    construction: &Arc<dyn InputConstructionFactory>,
) {
    operator.set_mem_tracker(tracker.clone());
    operator.set_construction_factory(construction.clone());
    operator.prepare().unwrap();
    operator.bind_runtime_state(runtime).unwrap();
    operator.activate(runtime).unwrap();
}
pub(in super::super) fn finalize(sources: &mut [Box<dyn Operator>], runtime: &RuntimeState) {
    let error = runtime.error_state();
    let mut done = vec![false; sources.len()];
    let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    for _ in 0..100_000 {
        for (i, source) in sources.iter_mut().enumerate() {
            if done[i] {
                continue;
            }
            let pages = WorkPages::new(ScanOutputPolicy {
                max_rows: NonZeroU32::new(13).unwrap(),
                soft_target_new_column_bytes: 13 * size_of::<u64>() as u64,
            });
            let mut turn = DriverTurn::with_pages(NonZeroU64::MIN, pages);
            let step = source
                .drive(&mut DriverStep::new(&error, &mut turn, &mut conversions))
                .unwrap();
            assert!(step.output.is_none());
            done[i] = matches!(step.next, NextStep::Finished);
        }
        if done.iter().all(|d| *d) {
            break;
        }
    }
    assert!(done.iter().all(|d| *d));
}
pub(in super::super) fn declaration(
    program: &Arc<LocalProgram>,
    participants: JoinParticipants,
) -> Arc<CompiledJoinFrame> {
    let node = program.graph().root();
    Arc::new(
        if matches!(
            program.graph().nodes()[node.index()].kind(),
            ProgramNodeKind::NestedLoopJoin { .. }
        ) {
            CompiledJoinFrame::new_nested_loop(program.clone(), node, participants, None).unwrap()
        } else {
            CompiledJoinFrame::new(
                program.clone(),
                Arc::new(CompiledHashJoinPlan::try_new(program, node).unwrap()),
                participants,
                None,
            )
        },
    )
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
        let tracker = MemTracker::new_root("B3 actual phased probe fixture");
        let construction = super::super::aggregate_fixture::runtime_construction_factory(
            tracker.clone(),
            error.clone(),
        );
        let e = CompiledJoinInputSinkFactory::new(declaration.clone(), error.clone(), None);
        let f = CompiledJoinFinalizeSourceFactory::new(declaration.clone(), error.clone());
        let q = CompiledJoinProbeProcessorFactory::new(declaration.clone(), error.clone());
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
            assert!(matches!(
                driver.advance_to_boundary().unwrap().next,
                NextStep::Finished
            ));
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
            op.begin_exit().unwrap();
            op.close().unwrap();
        }
        assert!(runtime.error().is_none());
    }
}
#[test]
fn time_slice_hot_hash_probe_drains_rejected_candidates_within_one_long_turn() {
    use super::super::family_fixture::delivery::{DeliveryBuffer, RecordingSink};
    use crate::exec::{
        operators::{
            LocalExchangeSourceFactory,
            local_exchanger::{LocalExchangePartitionSpec, LocalExchanger},
        },
        pipeline::{
            OperatorInstance,
            driver::{DriverState, PipelineDriver, PipelineDriverBindings},
        },
    };
    use crate::runtime::task::io::NoopTaskEventSink;
    use std::time::Duration;

    const WORK_PAGE_ROWS: u32 = 4;
    const CANDIDATES: usize = 129;
    let spec = Spec::hash(JoinKind::Inner, true);
    // All build rows share the probe hash key. Every original x < y
    // predicate is false, so neither a key miss nor a short-circuit can
    // explain the empty result.
    let probe_rows = [(Some(11), Some(CANDIDATES as i64))];
    let build_rows = (0..CANDIDATES as i64)
        .map(|value| (Some(11), Some(value)))
        .collect::<Vec<Row>>();
    assert!(oracle(spec, &probe_rows, &build_rows).is_empty());
    let mut packages = packages(&single_plan(spec, &probe_rows, &build_rows));
    let program = compile(packages.remove(&SINGLE).unwrap(), 1, true);
    let pages = WorkPages::new(ScanOutputPolicy {
        max_rows: NonZeroU32::new(WORK_PAGE_ROWS).unwrap(),
        ..ENGINE_OUTPUT_POLICY
    });

    for slice in [Duration::ZERO, Duration::from_secs(30)] {
        let declaration = declaration(
            &program,
            JoinParticipants {
                inputs: 1,
                finalizers: NonZeroUsize::MIN,
                probes: 1,
                tails: 0,
            },
        );
        let runtime = Arc::new(RuntimeState::default().with_test_query_memory());
        let error = runtime.error_state();
        let tracker = MemTracker::new_root("time slice hot hash probe");
        let construction = super::super::aggregate_fixture::runtime_construction_factory(
            tracker.clone(),
            error.clone(),
        );
        let mut build = CompiledJoinInputSinkFactory::new(declaration.clone(), error.clone(), None)
            .create(1, 0);
        let mut finalizers =
            [
                CompiledJoinFinalizeSourceFactory::new(declaration.clone(), error.clone())
                    .create(1, 0),
            ];
        bind(build.as_mut(), &runtime, &tracker, &construction);
        bind(finalizers[0].as_mut(), &runtime, &tracker, &construction);
        let mut build_driver = TestDriver::new(build.as_mut(), &runtime);
        build_driver
            .input_without_output(input(&program, &construction, false, &build_rows))
            .unwrap();
        build_driver.signal_eos().unwrap();
        assert!(matches!(
            build_driver.advance_to_boundary().unwrap().next,
            NextStep::Finished,
        ));
        finalize(&mut finalizers, &runtime);

        let exchange =
            LocalExchanger::new_with_limits(1, 1, LocalExchangePartitionSpec::Single, 1 << 20, 128);
        exchange
            .accept(None, input(&program, &construction, true, &probe_rows))
            .unwrap();
        assert!(exchange.finish_producer());
        let source = LocalExchangeSourceFactory::new(1, 1, exchange).create(1, 0);
        let output = DeliveryBuffer::default();
        let sink = RecordingSink::new(output.clone()).create(1, 0);
        let probe = CompiledJoinProbeProcessorFactory::new(declaration, error.clone()).create(1, 0);
        let operators = [source, probe, sink]
            .into_iter()
            .enumerate()
            .map(|(ordinal, mut operator)| {
                operator.set_mem_tracker(tracker.clone());
                operator.set_construction_factory(construction.clone());
                operator.prepare().unwrap();
                operator.bind_runtime_state(&runtime).unwrap();
                OperatorInstance::new(ordinal, operator, None, error.clone())
            })
            .collect();
        let bindings = PipelineDriverBindings::new(Arc::new(NoopTaskEventSink))
            .with_work_pages(pages)
            .with_query_memory(runtime.query_memory().cloned());
        let mut driver =
            PipelineDriver::from_prepared(0, operators, None, vec![], runtime, None, bindings);

        let mut state = driver.process(slice);
        if slice.is_zero() {
            let minimum_probe_pages = CANDIDATES.div_ceil(WORK_PAGE_ROWS as usize);
            let mut requeues = 0;
            while state == DriverState::Ready {
                assert_eq!(output.eof_count(), 0);
                assert!(output.take_chunks().is_empty());
                requeues += 1;
                assert!(requeues <= CANDIDATES + 16, "hot probe made no progress");
                state = driver.process(slice);
            }
            assert!(requeues >= minimum_probe_pages);
        }
        // The compiled probe rejects EOS while its candidate cursor is
        // live. Reaching final EOF proves every page ran before this return.
        assert_eq!(state, DriverState::Finished, "slice {slice:?}");
        let delivered = output.take();
        assert!(delivered.chunks.is_empty());
        assert_eq!(delivered.eof, 1);
        drop(driver);
        let [finalizer] = finalizers;
        for mut operator in [build, finalizer] {
            operator.begin_exit().unwrap();
            operator.close().unwrap();
        }
    }
}

fn empty_build_probe(
    program: &Arc<LocalProgram>,
) -> (
    Box<dyn Operator>,
    Arc<CompiledJoinFrame>,
    RuntimeState,
    Arc<dyn InputConstructionFactory>,
) {
    let declaration = declaration(
        program,
        JoinParticipants {
            inputs: 1,
            finalizers: NonZeroUsize::MIN,
            probes: 1,
            tails: 0,
        },
    );
    let runtime = RuntimeState::default().with_test_query_memory();
    let error = runtime.error_state();
    let tracker = MemTracker::new_root("B3 zero physical build control");
    let construction = super::super::aggregate_fixture::runtime_construction_factory(
        tracker.clone(),
        error.clone(),
    );
    let mut e =
        CompiledJoinInputSinkFactory::new(declaration.clone(), error.clone(), None).create(1, 0);
    let mut f =
        CompiledJoinFinalizeSourceFactory::new(declaration.clone(), error.clone()).create(1, 0);
    let mut q =
        CompiledJoinProbeProcessorFactory::new(declaration.clone(), error.clone()).create(1, 0);
    for op in [&mut e, &mut f, &mut q] {
        bind(op.as_mut(), &runtime, &tracker, &construction);
    }
    let mut driver = TestDriver::new(e.as_mut(), &runtime);
    driver.signal_eos().unwrap();
    driver.advance_to_boundary().unwrap();
    finalize(std::slice::from_mut(&mut f), &runtime);
    e.begin_exit().unwrap();
    f.begin_exit().unwrap();
    (q, declaration, runtime, construction)
}

pub(crate) fn with_open_nested_mark_probe(inspect: impl FnOnce(&mut dyn Operator, &RuntimeState)) {
    let right_rows = vec![(None, Some(20)); 600];
    let mut packages = packages(&single_plan(
        Spec::nested(JoinKind::LeftMark, true),
        &LEFT_ROWS[..1],
        &right_rows,
    ));
    let program = compile(packages.remove(&SINGLE).unwrap(), 1, true);
    let declaration = declaration(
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
    let tracker = MemTracker::new_root("left mark cancelled probe");
    let construction = super::super::aggregate_fixture::runtime_construction_factory(
        tracker.clone(),
        error.clone(),
    );
    let mut build =
        CompiledJoinInputSinkFactory::new(declaration.clone(), error.clone(), None).create(1, 0);
    let mut finalize_build =
        CompiledJoinFinalizeSourceFactory::new(declaration.clone(), error.clone()).create(1, 0);
    let mut probe =
        CompiledJoinProbeProcessorFactory::new(declaration.clone(), error.clone()).create(1, 0);
    for operator in [&mut build, &mut finalize_build, &mut probe] {
        bind(operator.as_mut(), &runtime, &tracker, &construction);
    }
    let mut build_driver = TestDriver::new(build.as_mut(), &runtime);
    build_driver
        .input_without_output(input(&program, &construction, false, &right_rows))
        .unwrap();
    build_driver.signal_eos().unwrap();
    assert!(matches!(
        build_driver.advance_to_boundary().unwrap().next,
        NextStep::Finished
    ));
    finalize(std::slice::from_mut(&mut finalize_build), &runtime);
    let pages = WorkPages::new(ScanOutputPolicy {
        max_rows: NonZeroU32::new(4).unwrap(),
        ..ENGINE_OUTPUT_POLICY
    });
    let mut turn = DriverTurn::with_pages(NonZeroU64::MIN, pages);
    let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut step = DriverStep::new(&error, &mut turn, &mut conversions);
    let InputResult::Accepted(admission) = probe.try_push(
        &mut step,
        RawInput::new(input(&program, &construction, true, &LEFT_ROWS[..1]), None),
    ) else {
        panic!("expected an accepted probe while build pages are held");
    };
    assert!(admission.unwrap().output.is_none());
    assert!(probe.drive(&mut step).unwrap().output.is_none());
    let page = probe
        .drive(&mut DriverStep::new(&error, &mut turn, &mut conversions))
        .unwrap();
    assert!(page.output.is_none());
    assert!(matches!(page.next, NextStep::Runnable));
    assert!(tracker.current() > 0);
    inspect(probe.as_mut(), &runtime);
    for mut operator in [probe, build, finalize_build] {
        operator.begin_exit().unwrap();
        operator.close().unwrap();
    }
    drop(construction);
    drop(declaration);
    assert_eq!(tracker.current(), 0);
}

#[test]
fn b3_b0_control_finishes_without_unadmitted_probe_input_or_upstream_eos() {
    let mut packages = packages(&single_plan(
        Spec::hash(JoinKind::Inner, false),
        &LEFT_ROWS,
        &[],
    ));
    let program = compile(packages.remove(&SINGLE).unwrap(), 1, true);
    let (mut q, declaration, runtime, _) = empty_build_probe(&program);
    let error = runtime.error_state();
    let mut turn = DriverTurn::new(NonZeroU64::MIN);
    let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut ctx = DriverStep::new(&error, &mut turn, &mut conversions);
    assert!(matches!(
        q.poll_control(&mut ctx).unwrap(),
        ControlStep::Runnable
    ));
    let finished = q.drive(&mut ctx).unwrap();
    assert!(matches!(finished.next, NextStep::Finished));
    assert!(finished.output.is_none());
    assert!(
        declaration
            .prepared()
            .unwrap()
            .completion
            .published()
            .unwrap()
            .is_some()
    );
    q.begin_exit().unwrap();
    assert!(runtime.error().is_none());
}
#[test]
fn empty_build_in_drain_fragment_waits_for_probe_eos() {
    for spec in [
        Spec::hash(JoinKind::Inner, false),
        Spec::nested(JoinKind::Inner, false),
    ] {
        let mut packages = packages(&drain_input_join_plan(spec, &LEFT_ROWS, &[]));
        let program = compile(packages.remove(&SINGLE).unwrap(), 1, true);
        assert_eq!(
            program.input_completion(),
            novarocks_local_program::InputCompletion::MustDrain
        );
        let (mut probe, _, runtime, construction) = empty_build_probe(&program);
        let error = runtime.error_state();
        let mut turn = DriverTurn::new(NonZeroU64::MIN);
        let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
        let mut step = DriverStep::new(&error, &mut turn, &mut conversions);
        assert!(matches!(
            probe.poll_control(&mut step).unwrap(),
            ControlStep::Active
        ));
        let mut driver = TestDriver::new(probe.as_mut(), &runtime);
        driver
            .input_without_output(input(&program, &construction, true, &LEFT_ROWS[..1]))
            .unwrap();
        driver
            .input_without_output(input(&program, &construction, true, &LEFT_ROWS[1..]))
            .unwrap();
        driver.signal_eos().unwrap();
        assert!(matches!(
            driver.advance_to_boundary().unwrap().next,
            NextStep::Finished
        ));
        probe.begin_exit().unwrap();
        probe.close().unwrap();
        assert!(runtime.error().is_none());
    }
}

#[test]
fn empty_probe_in_drain_fragment_keeps_the_build_exchange_live() {
    use crate::exec::operators::ExchangeSourceFactory;
    use crate::runtime::task::io::ExchangeReceiverKey;
    use novarocks_execution_types::{ExchangeCloseDisposition, ExchangeStreamClose};

    for spec in [
        Spec::hash(JoinKind::Inner, false),
        Spec::nested(JoinKind::Inner, true),
    ] {
        let mut packages = packages(&exchange_plan(
            spec,
            Placement::Broadcast,
            &[],
            &RIGHT_ROWS[..1],
            FragmentInputCompletion::MustDrain,
        ));
        let program = compile(packages.remove(&JOIN).unwrap(), JOIN_DOP, false);
        let probe_source = compile(packages.remove(&LEFT_SOURCE).unwrap(), 1, false);
        let build_source = compile(packages.remove(&RIGHT_SOURCE).unwrap(), 1, false);
        let fixture = Fixture::new();
        let instance = JOIN_FINSTS[0];
        let bindings = register_all(
            &fixture,
            &program,
            instance,
            &BTreeMap::from([
                (LEFT_SOURCE.get(), vec![LEFT_FINST]),
                (RIGHT_SOURCE.get(), vec![RIGHT_FINST]),
            ]),
            &fixture.port,
        );
        let transmitter = LoopbackTransmitter::new(fixture.transport.clone());
        let run_source = |source: &Arc<LocalProgram>, sender| {
            try_run_in_fixture(
                &fixture,
                source,
                stream_sink(
                    &fixture,
                    source,
                    sender,
                    vec![destination(instance, sender, 0, 1)],
                    &transmitter,
                ),
                ExchangeBindings::default(),
                sender,
            )
            .unwrap();
        };
        let runtime = fixture.state(instance);
        let error = runtime.error_state();
        let tracker = runtime.mem_tracker().unwrap();
        let construction = fixture.creation(instance);
        let drain_exchange = |source_fragment: FragmentId, sender| {
            let input = program
                .exchange_inputs()
                .values()
                .find(|input| input.source_fragment == source_fragment.get())
                .unwrap();
            let node = i32::try_from(input.receiver_node).unwrap();
            let mut source =
                ExchangeSourceFactory::new_compiled(node, bindings.get(node).unwrap()).create(1, 0);
            bind(source.as_mut(), &runtime, &tracker, &construction);
            let chunks = TestDriver::new(source.as_mut(), &runtime)
                .collect_until_finished()
                .unwrap();
            let key = ExchangeReceiverKey {
                task_key: instance,
                node_id: node,
            };
            let stream = fixture.stream(sender, instance, node, 0);
            assert!(matches!(
                fixture
                    .port
                    .stream_close_facts(key, &[stream])
                    .unwrap()
                    .as_slice(),
                [ExchangeStreamClose {
                    disposition: ExchangeCloseDisposition::Consumed { .. },
                    ..
                }]
            ));
            chunks
        };
        let declaration = declaration(
            &program,
            JoinParticipants {
                inputs: 1,
                finalizers: NonZeroUsize::MIN,
                probes: 1,
                tails: 0,
            },
        );
        let mut build = CompiledJoinInputSinkFactory::new(declaration.clone(), error.clone(), None)
            .create(1, 0);
        let mut finalize_build =
            CompiledJoinFinalizeSourceFactory::new(declaration.clone(), error.clone()).create(1, 0);
        let mut probe =
            CompiledJoinProbeProcessorFactory::new(declaration, error.clone()).create(1, 0);
        for operator in [&mut build, &mut finalize_build, &mut probe] {
            bind(operator.as_mut(), &runtime, &tracker, &construction);
        }

        run_source(&probe_source, LEFT_FINST);
        assert!(drain_exchange(LEFT_SOURCE, LEFT_FINST).is_empty());
        let mut probe = TestDriver::new(probe.as_mut(), &runtime);
        probe.signal_eos().unwrap();
        let NextStep::Wait(wait) = probe.advance_to_boundary().unwrap().next else {
            panic!("strict empty probe must retain demand while build is still open");
        };
        assert!(!wait.is_ready());
        let mut turn = DriverTurn::new(NonZeroU64::MIN);
        let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
        let mut step = DriverStep::new(&error, &mut turn, &mut conversions);
        assert!(matches!(
            build.poll_control(&mut step).unwrap(),
            ControlStep::Active
        ));

        run_source(&build_source, RIGHT_FINST);
        let chunks = drain_exchange(RIGHT_SOURCE, RIGHT_FINST);
        assert_eq!(chunks.iter().map(|chunk| chunk.len()).sum::<usize>(), 1);
        let mut build = TestDriver::new(build.as_mut(), &runtime);
        for chunk in chunks {
            build.input_without_output(chunk).unwrap();
        }
        build.signal_eos().unwrap();
        assert!(matches!(
            build.advance_to_boundary().unwrap().next,
            NextStep::Finished
        ));
        finalize(std::slice::from_mut(&mut finalize_build), &runtime);
        assert!(wait.is_ready());
        assert!(probe.collect_until_finished().unwrap().is_empty());
        for operator in [
            build.operator_mut(),
            probe.operator_mut(),
            finalize_build.as_mut(),
        ] {
            operator.begin_exit().unwrap();
            operator.close().unwrap();
        }
        assert!(runtime.error().is_none());
    }
}

#[test]
fn b3_b0_retains_receiver_owned_throwing_probe_key_and_original_required_error() {
    let mut packages = packages(&overflow_plan(Overflow::ProbeKey));
    let program = compile(packages.remove(&SINGLE).unwrap(), 1, true);
    let (mut q, declaration, runtime, construction) = empty_build_probe(&program);
    let error = runtime.error_state();
    let mut turn = DriverTurn::new(NonZeroU64::MIN);
    let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut ctx = DriverStep::new(&error, &mut turn, &mut conversions);
    assert!(matches!(
        q.try_push(
            &mut ctx,
            RawInput::new(input(&program, &construction, true, &LEFT_ROWS[..1]), None)
        ),
        InputResult::Accepted(_)
    ));
    assert!(matches!(
        q.poll_control(&mut ctx).unwrap(),
        ControlStep::Runnable
    ));
    let failure = match q.drive(&mut ctx) {
        Err(cause) => cause,
        Ok(_) => panic!("B0 must evaluate the already accepted key"),
    };
    let ExecutionFailureCause::RequiredRow(required) = failure.cause() else {
        panic!("original required key error: {failure:?}");
    };
    assert_eq!(required.batch_row(), 0);
    assert_eq!(
        required.root(),
        join_condition(&program, program.graph().root()).keys()[0]
            .probe
            .root
    );
    assert!(declaration.prepared().unwrap().completion.check().is_err());
}

#[test]
fn b3_independent_t_sources_wait_for_q_and_last_page_handoff_with_partial_consumer_close() {
    use crate::exec::operators::{
        LocalExchangeSinkFactory, LocalExchangeSourceFactory,
        hashjoin::compiled_hash_join::CompiledJoinTailSourceFactory,
        local_exchanger::LocalExchanger,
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
        let handoff = LocalExchanger::new_handoff(6, 2, 1);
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
        let tracker = MemTracker::new_root("B3 actual Q T handoff fixture");
        let construction = super::super::aggregate_fixture::runtime_construction_factory(
            tracker.clone(),
            error.clone(),
        );
        let e = CompiledJoinInputSinkFactory::new(declaration.clone(), error.clone(), None);
        let f = CompiledJoinFinalizeSourceFactory::new(declaration.clone(), error.clone());
        let q = CompiledJoinProbeProcessorFactory::new(declaration.clone(), error.clone());
        let t = CompiledJoinTailSourceFactory::new(declaration.clone(), error.clone());
        let mut inputs: Vec<_> = (0..2).map(|id| e.create(2, id)).collect();
        let mut finalizers: Vec<_> = (0..2).map(|id| f.create(2, id)).collect();
        let mut probes: Vec<_> = (0..4).map(|id| q.create(4, id)).collect();
        let mut tails: Vec<_> = (0..2).map(|id| t.create(2, id)).collect();
        let sink = LocalExchangeSinkFactory::new(0, handoff.clone());
        let mut sinks: Vec<_> = (0..6).map(|id| sink.create(6, id)).collect();
        let consumer = LocalExchangeSourceFactory::new(0, 1, handoff.clone());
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
        consumers[0].begin_exit().unwrap();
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
                        TestDriver::new(sinks[id].as_mut(), &runtime)
                            .input_without_output(page)
                            .unwrap();
                        let received = TestDriver::new(consumers[1].as_mut(), &runtime)
                            .advance_to_boundary()
                            .unwrap();
                        output.push(
                            received
                                .output
                                .expect("actual handoff retains probe output"),
                        );
                    }
                    if matches!(step.next, NextStep::NeedInput) {
                        break;
                    }
                }
            }
            if id < 3 {
                driver.signal_eos().unwrap();
                assert!(matches!(
                    driver.advance_to_boundary().unwrap().next,
                    NextStep::Finished
                ));
                let mut sink = TestDriver::new(sinks[id].as_mut(), &runtime);
                sink.signal_eos().unwrap();
                sink.advance_to_boundary().unwrap();
            }
        }
        let mut turn = DriverTurn::new(NonZeroU64::MIN);
        let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
        let pending = tails[0]
            .drive(&mut DriverStep::new(&error, &mut turn, &mut conversions))
            .unwrap();
        assert!(matches!(pending.next, NextStep::Wait(_)));
        assert!(pending.output.is_none());
        let mut last_q = TestDriver::new(probes[3].as_mut(), &runtime);
        last_q.signal_eos().unwrap();
        assert!(matches!(
            last_q.advance_to_boundary().unwrap().next,
            NextStep::Finished
        ));
        let mut sink = TestDriver::new(sinks[3].as_mut(), &runtime);
        sink.signal_eos().unwrap();
        sink.advance_to_boundary().unwrap();
        // Allow the retained interval and its result construction to coexist.
        // The fixture still refuses scratch for a full R3 pair page.
        let full_page_bytes =
            WorkPages::ENGINE.rows() * size_of::<crate::exec::operators::hashjoin::JoinPairRow>();
        let headroom = i64::try_from(full_page_bytes / 4).unwrap();
        tracker
            .install_limit_once(tracker.current() + headroom)
            .unwrap();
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
                    let received = TestDriver::new(consumers[1].as_mut(), &runtime)
                        .advance_to_boundary()
                        .unwrap();
                    output.push(received.output.expect("actual handoff retains tail output"));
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
            .chain(consumers.iter_mut())
        {
            op.begin_exit().unwrap();
            op.close().unwrap();
        }
        assert!(runtime.error().is_none());
    }
}

#[test]
fn join_tail_drains_the_held_range_before_another_driver_claims_fresh_rows() {
    use crate::exec::operators::{
        LocalExchangeSinkFactory, LocalExchangeSourceFactory,
        hashjoin::compiled_hash_join::CompiledJoinTailSourceFactory,
        local_exchanger::LocalExchanger,
    };
    use crate::exec::pipeline::{shape::SourceDrain, step::StepResult};

    let build_rows: Vec<Row> = (0..2048)
        .map(|row| (Some(i64::from(row)), Some(-i64::from(row))))
        .collect();
    let spec = Spec::hash(JoinKind::RightOuter, true);
    let mut packages = packages(&single_plan(spec, &[], &RIGHT_ROWS[..1]));
    let program = compile(packages.remove(&SINGLE).unwrap(), 1, true);
    let handoff = LocalExchanger::new_handoff(3, 1, 1);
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
    let tracker = MemTracker::new_root("Join tail drain range fixture");
    let construction = super::super::aggregate_fixture::runtime_construction_factory(
        tracker.clone(),
        error.clone(),
    );
    let mut build =
        CompiledJoinInputSinkFactory::new(declaration.clone(), error.clone(), None).create(1, 0);
    let mut finalizers =
        [CompiledJoinFinalizeSourceFactory::new(declaration.clone(), error.clone()).create(1, 0)];
    let mut probe =
        CompiledJoinProbeProcessorFactory::new(declaration.clone(), error.clone()).create(1, 0);
    let factory = CompiledJoinTailSourceFactory::new(declaration.clone(), error.clone());
    let mut tails = [factory.create(2, 0), factory.create(2, 1)];
    let sink = LocalExchangeSinkFactory::new(0, handoff.clone());
    let mut sinks = [sink.create(3, 0), sink.create(3, 1), sink.create(3, 2)];
    let mut consumer = LocalExchangeSourceFactory::new(0, 1, handoff.clone()).create(1, 0);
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
        operator.begin_exit().unwrap();
        operator.close().unwrap();
    }
    assert!(runtime.error().is_none());
}
