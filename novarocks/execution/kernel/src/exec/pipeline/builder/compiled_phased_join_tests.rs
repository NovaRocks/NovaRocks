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
            CompiledHashJoinPlan, CompiledJoinFrame, JoinFinalizeSourceOperatorFactory,
            JoinInputSinkOperatorFactory, JoinProbeOperatorFactory,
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
    shared_stage::key_bitmap::KeyBitmap,
};
#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use crate::runtime::runtime_state::RuntimeState;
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
    _tracker: &Arc<LayoutProbe>,
    construction: &Arc<dyn InputConstructionFactory>,
) {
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
fn time_slice_hot_hash_probe_drains_rejected_candidates_within_one_long_turn() {
    use super::super::family_fixture::delivery::{DeliveryBuffer, RecordingSink};
    use crate::exec::{
        operators::{
            LocalExchangeSourceOperatorFactory,
            local_exchange::{LocalExchange, LocalExchangePartitionSpec},
        },
        pipeline::{
            OperatorInstance,
            driver::{Driver, DriverBindings, DriverState},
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
        let tracker = LayoutProbe::new("time slice hot hash probe");
        let construction = super::super::aggregate_fixture::runtime_construction_factory(
            tracker.clone(),
            error.clone(),
        );
        let mut build = JoinInputSinkOperatorFactory::new(declaration.clone(), error.clone(), None)
            .create(1, 0);
        let mut finalizers =
            [
                JoinFinalizeSourceOperatorFactory::new(declaration.clone(), error.clone())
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
            LocalExchange::with_watermark(1, 1, LocalExchangePartitionSpec::Single, 1 << 20);
        exchange
            .accept(input(&program, &construction, true, &probe_rows))
            .unwrap();
        assert!(exchange.finish_producer());
        let source = LocalExchangeSourceOperatorFactory::new(1, 1, exchange).create(1, 0);
        let output = DeliveryBuffer::default();
        let sink = RecordingSink::new(output.clone()).create(1, 0);
        let probe = JoinProbeOperatorFactory::new(declaration, error.clone()).create(1, 0);
        let operators = [source, probe, sink]
            .into_iter()
            .enumerate()
            .map(|(ordinal, mut operator)| {
                operator.set_construction_factory(construction.clone());
                operator.prepare().unwrap();
                operator.bind_runtime_state(&runtime).unwrap();
                OperatorInstance::new(ordinal, operator, error.clone())
            })
            .collect();
        let bindings = DriverBindings::new(Arc::new(NoopTaskEventSink))
            .with_work_pages(pages)
            .with_query_memory(runtime.query_memory().cloned());
        let mut driver = Driver::from_prepared(0, operators, None, vec![], runtime, None, bindings);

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
            exit_now(operator.as_mut(), ExitReason::Finished).unwrap();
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
    let tracker = LayoutProbe::new("B3 zero physical build control");
    let construction = super::super::aggregate_fixture::runtime_construction_factory(
        tracker.clone(),
        error.clone(),
    );
    let mut e =
        JoinInputSinkOperatorFactory::new(declaration.clone(), error.clone(), None).create(1, 0);
    let mut f =
        JoinFinalizeSourceOperatorFactory::new(declaration.clone(), error.clone()).create(1, 0);
    let mut q = JoinProbeOperatorFactory::new(declaration.clone(), error.clone()).create(1, 0);
    for op in [&mut e, &mut f, &mut q] {
        bind(op.as_mut(), &runtime, &tracker, &construction);
    }
    let mut driver = TestDriver::new(e.as_mut(), &runtime);
    driver.signal_eos().unwrap();
    driver.advance_to_boundary().unwrap();
    finalize(std::slice::from_mut(&mut f), &runtime);
    exit_now(e.as_mut(), ExitReason::Finished).unwrap();
    exit_now(f.as_mut(), ExitReason::Finished).unwrap();
    (q, declaration, runtime, construction)
}

/// `inspect` ends the open probe's exit itself.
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
    let tracker = LayoutProbe::new("left mark cancelled probe");
    let construction = super::super::aggregate_fixture::runtime_construction_factory(
        tracker.clone(),
        error.clone(),
    );
    let mut build =
        JoinInputSinkOperatorFactory::new(declaration.clone(), error.clone(), None).create(1, 0);
    let mut finalize_build =
        JoinFinalizeSourceOperatorFactory::new(declaration.clone(), error.clone()).create(1, 0);
    let mut probe = JoinProbeOperatorFactory::new(declaration.clone(), error.clone()).create(1, 0);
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
        RawInput::new(input(&program, &construction, true, &LEFT_ROWS[..1])),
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
    drop(probe);
    for mut operator in [build, finalize_build] {
        exit_now(operator.as_mut(), ExitReason::Finished).unwrap();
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
    exit_now(q.as_mut(), ExitReason::Finished).unwrap();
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
        exit_now(probe.as_mut(), ExitReason::Finished).unwrap();
        assert!(runtime.error().is_none());
    }
}

#[test]
fn empty_probe_in_drain_fragment_keeps_the_build_exchange_live() {
    use crate::exec::operators::ExchangeOperatorFactory;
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
                    vec![destination(&fixture, instance, 0, 1)],
                    &transmitter,
                ),
                ExchangeBindings::default(),
                sender,
            )
            .unwrap();
        };
        let runtime = fixture.state(instance);
        let error = runtime.error_state();
        let tracker = LayoutProbe::new("phased join");
        let construction = super::super::aggregate_fixture::runtime_construction_factory(
            tracker.clone(),
            runtime.error_state(),
        );
        let drain_exchange = |source_fragment: FragmentId| {
            let input = program
                .exchange_inputs()
                .values()
                .find(|input| input.source_fragment == source_fragment.get())
                .unwrap();
            let node = i32::try_from(input.receiver_node).unwrap();
            let mut source =
                ExchangeOperatorFactory::new_compiled(node, bindings.get(node).unwrap())
                    .create(1, 0);
            bind(source.as_mut(), &runtime, &tracker, &construction);
            let chunks = TestDriver::new(source.as_mut(), &runtime)
                .collect_until_finished()
                .unwrap();
            assert!(matches!(
                bindings.get(node).unwrap().stream_closes().as_slice(),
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
        let mut build = JoinInputSinkOperatorFactory::new(declaration.clone(), error.clone(), None)
            .create(1, 0);
        let mut finalize_build =
            JoinFinalizeSourceOperatorFactory::new(declaration.clone(), error.clone()).create(1, 0);
        let mut probe = JoinProbeOperatorFactory::new(declaration, error.clone()).create(1, 0);
        for operator in [&mut build, &mut finalize_build, &mut probe] {
            bind(operator.as_mut(), &runtime, &tracker, &construction);
        }

        run_source(&probe_source, LEFT_FINST);
        assert!(drain_exchange(LEFT_SOURCE).is_empty());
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
        let chunks = drain_exchange(RIGHT_SOURCE);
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
            exit_now(operator, ExitReason::Finished).unwrap();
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
            RawInput::new(input(&program, &construction, true, &LEFT_ROWS[..1]))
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

/// Hash join probes over one published build, driven one page at a time.
/// Rows of the build side keep their input order as match bitmap rows.
pub(crate) struct OpenHashProbes {
    pub(crate) runtime: RuntimeState,
    pub(crate) tracker: Arc<LayoutProbe>,
    pub(crate) matches: Option<Arc<KeyBitmap>>,
    pub(crate) probes: Vec<Box<dyn Operator>>,
    program: Arc<LocalProgram>,
    construction: Arc<dyn InputConstructionFactory>,
    declaration: Arc<CompiledJoinFrame>,
}
/// `x < y`, or `x < y + i64::MAX`, which fails for every positive `y`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ProbeResidual {
    None,
    LessThan,
    Overflowing,
}
impl OpenHashProbes {
    pub(crate) fn new(
        kind: JoinKind,
        build_side: JoinSide,
        residual: ProbeResidual,
        build_rows: &[Row],
        probes: usize,
    ) -> Self {
        let spec = Spec {
            family: Family::Hash {
                build_side,
                null_safe: false,
            },
            kind,
            residual: residual != ProbeResidual::None,
            permuted: false,
        };
        let plan = single_plan_with_predicate(
            spec,
            &[],
            &[],
            1,
            residual == ProbeResidual::Overflowing,
            FragmentInputCompletion::MustDrain,
            None,
        );
        let program = compile(packages(&plan).remove(&SINGLE).unwrap(), 1, true);
        let declaration = declaration(
            &program,
            JoinParticipants {
                inputs: 1,
                finalizers: NonZeroUsize::MIN,
                probes,
                tails: 0,
            },
        );
        let runtime = RuntimeState::default().with_test_query_memory();
        let error = runtime.error_state();
        let tracker = LayoutProbe::new("open hash probes");
        let construction = super::super::aggregate_fixture::runtime_construction_factory(
            tracker.clone(),
            error.clone(),
        );
        let mut build = JoinInputSinkOperatorFactory::new(declaration.clone(), error.clone(), None)
            .create(1, 0);
        let mut finalizer =
            JoinFinalizeSourceOperatorFactory::new(declaration.clone(), error.clone()).create(1, 0);
        let factory = JoinProbeOperatorFactory::new(declaration.clone(), error);
        let dop = i32::try_from(probes).unwrap();
        let mut probes = (0..dop)
            .map(|driver| factory.create(dop, driver))
            .collect::<Vec<_>>();
        for operator in [&mut build, &mut finalizer].into_iter().chain(&mut probes) {
            bind(operator.as_mut(), &runtime, &tracker, &construction);
        }
        let mut driver = TestDriver::new(build.as_mut(), &runtime);
        if !build_rows.is_empty() {
            driver
                .input_without_output(input(&program, &construction, false, build_rows))
                .unwrap();
        }
        driver.signal_eos().unwrap();
        assert!(matches!(
            driver.advance_to_boundary().unwrap().next,
            NextStep::Finished
        ));
        finalize(std::slice::from_mut(&mut finalizer), &runtime);
        for mut operator in [build, finalizer] {
            exit_now(operator.as_mut(), ExitReason::Finished).unwrap();
        }
        let published = declaration.prepared().unwrap().completion.published();
        let matches = published.unwrap().unwrap().artifact.matches.clone();
        Self {
            runtime,
            tracker,
            matches,
            probes,
            program,
            construction,
            declaration,
        }
    }
    pub(crate) fn batch(&self, rows: &[Row]) -> crate::exec::chunk::Chunk {
        input(&self.program, &self.construction, true, rows)
    }
    pub(crate) fn marked(&self, rows: usize) -> Vec<bool> {
        let matches = self.matches.as_ref().expect("build rows are marked");
        (0..rows)
            .map(|row| matches.is_marked(row).unwrap())
            .collect()
    }
    /// The build may be read by a tail only while no probe has failed.
    pub(crate) fn completion_error(&self) -> Option<crate::runtime::task::ExecutionFailure> {
        let frame = self.declaration.prepared().unwrap();
        frame.completion.check().err()
    }
    pub(crate) fn close(self, reason: ExitReason) {
        let Self {
            runtime,
            tracker,
            matches,
            probes,
            program,
            construction,
            declaration,
        } = self;
        for mut probe in probes {
            exit_now(probe.as_mut(), reason).unwrap();
        }
        drop((matches, declaration, construction, program, runtime));
        assert_eq!(tracker.current(), 0);
    }
}
