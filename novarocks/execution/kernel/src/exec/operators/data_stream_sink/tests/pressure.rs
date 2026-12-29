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

//! Inspect the sealed Arrow queue, branch admission generations and original
//! sender payloads across controlled driver steps. The normal test allocator
//! does not automatically attribute Arrow or encoded allocations.

use super::*;
use crate::exec::operators::{
    LocalExchangeSourceOperatorFactory,
    compiled_multicast::CompiledMulticastFactory,
    local_exchange::{LocalExchange, LocalExchangePartitionSpec},
};
use crate::exec::pipeline::{
    driver::{Driver, DriverState},
    driver_step::DriverTurn,
    input::RawInput,
    operator::BlockedReason,
    operator_exit::test_support::poll_driver_exit,
    step::{AdmissionNext, InputResult, UpstreamPull},
    test_driver::TestDriver,
};
use crate::runtime::execution_runtime::{component_worker_runtime, test_execution_function_set};
use novarocks_execution_types::ExchangeDeliveryRequirement;
use std::{cell::Cell, num::NonZeroU64, rc::Rc};

type Boundary = Box<dyn FnOnce(&DataStreamSinkOperator)>;
thread_local! {
    static BUFFERED: Cell<Option<Boundary>> = const { Cell::new(None) };
    static PUBLISHED: Cell<Option<Boundary>> = const { Cell::new(None) };
}

pub(in crate::exec::operators::data_stream_sink) fn after_buffer(sink: &DataStreamSinkOperator) {
    if let Some(hook) = BUFFERED.take() {
        hook(sink);
    }
}

pub(in crate::exec::operators::data_stream_sink) fn after_publication(
    sink: &DataStreamSinkOperator,
) {
    if let Some(hook) = PUBLISHED.take() {
        hook(sink);
    }
}

fn buffer(limit: usize) -> Arc<ExchangeSendBuffer> {
    Arc::new(ExchangeSendBuffer::new(
        limit,
        Arc::new(AtomicUsize::new(0)),
    ))
}

fn branch(
    fixture: &Fixture,
    id: i64,
    output: &Arc<ExchangeSendBuffer>,
    eager: bool,
    delivery: ExchangeDeliveryRequirement,
) -> DataStreamSinkOperatorFactory {
    let destination = destination_with_task_id(fixture, id);
    let gates = ExchangeEdgeGates::try_new([(
        edge_id(1),
        vec![ExchangeDestinationKey::new(destination.task_identity(), 1)],
    )])
    .unwrap();
    gates.open(&[edge_id(1)]).unwrap();
    let input = DataStreamSinkOperatorFactoryInput::try_new(
        1,
        DataStreamPartitionType::Unpartitioned,
        delivery,
        vec![1],
        vec![destination],
    )
    .unwrap();
    DataStreamSinkOperatorFactory::new(
        input,
        UniqueId::new(1, 2),
        1,
        fixture.transport(),
        output.clone(),
        StreamOutputPolicy {
            eager,
            ..StreamOutputPolicy::TEST
        },
    )
    .with_frozen_output(&frozen_test_output(typed_int64_chunk(0).chunk_schema()))
    .with_edge_gates(gates)
}

fn prepare(sink: &mut dyn Operator, state: &RuntimeState) {
    sink.set_construction_factory(crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        LayoutProbe::new("exchange pressure"), state.error_state(),
    ).unwrap());
    sink.bind_runtime_state(state).unwrap();
    sink.prepare().unwrap();
}

fn driver(state: &RuntimeState, mut sink: Box<dyn Operator>) -> (Driver, Arc<LocalExchange>) {
    prepare(sink.as_mut(), state);
    let source = LocalExchange::with_watermark(1, 1, LocalExchangePartitionSpec::Single, 1 << 20);
    let driver = Driver::new(
        0,
        vec![
            LocalExchangeSourceOperatorFactory::new(1, 1, source.clone()).create(1, 0),
            sink,
        ],
        None,
        Vec::new(),
        Arc::new(state.clone()),
        None,
    );
    (driver, source)
}

fn run(driver: &mut Driver) -> DriverState {
    for _ in 0..100 {
        match driver.process(Duration::from_secs(1)) {
            DriverState::Ready => continue,
            state => return state,
        }
    }
    panic!("the finite exchange input never reached a boundary")
}

/// The driver ran out of work, but its sink still owes the peer a tail.
fn assert_leaving_with_tail(driver: &mut Driver) {
    assert_eq!(driver.terminal(), Some(&DriverState::Finished));
    assert!(poll_driver_exit(driver).is_pending());
}

fn grant_tail(driver: &mut Driver, transport: &UnitTransport) {
    let (wake, generation) = driver.exit_wait();
    transport.grant_pending();
    assert_ne!(wake.generation(), generation);
    assert!(poll_driver_exit(driver).is_ready());
}

fn assert_output(fixture: &Fixture, destinations: &[i64], batches: &[&[i64]]) {
    let decoder = prepared_destination(fixture);
    let frames = fixture.transport().frames();
    let ends = fixture.transport().take_ends();
    assert_eq!(
        frames
            .iter()
            .map(|frame| frame.receiver.units.len())
            .sum::<usize>(),
        destinations.len() * batches.len()
    );
    assert_eq!(ends.len(), destinations.len());
    for &id in destinations {
        let key = fixture.destination_task(u32::try_from(id).unwrap());
        let units = frames
            .iter()
            .filter(|frame| frame.receiver.stream.destination() == key)
            .flat_map(|frame| frame.receiver.units.iter())
            .collect::<Vec<_>>();
        assert_eq!(units.len(), batches.len());
        for (i, (unit, batch)) in units.iter().zip(batches).enumerate() {
            assert_eq!(unit.range.sequence.get(), i as u64 + 1);
            assert_eq!(decoded_int64_rows(&decoder, &unit.payload), *batch);
        }
        let end = ends
            .iter()
            .find(|(stream, _)| stream.destination() == key)
            .unwrap();
        assert_eq!(end.1.sequence.get(), batches.len() as u64 + 1);
    }
}

#[test]
fn a_full_pool_allows_a_sealed_first_publication_and_only_eof_seals_a_tail() {
    for (eager, early_close, abort) in [
        (true, false, false),
        (false, true, false),
        (false, false, false),
        (true, false, true),
    ] {
        let (runtime, manager, pump) = component_worker_runtime(test_execution_function_set());
        let (fixture, _owner) = Fixture::with_runtime(runtime.clone());
        let state = fixture.state().with_test_query_memory();
        let pool = manager.pool_handle().unwrap();
        pool.publish_capacity_bytes(1 << 20);
        let output = runtime.new_exchange_send_buffer();
        let factory = branch(
            &fixture,
            41,
            &output,
            eager,
            ExchangeDeliveryRequirement::DemandDriven,
        );
        let (mut driver, source) = driver(&state, factory.create(1, 0));
        let transport = fixture.transport();
        transport.withhold_grants();
        source.accept(typed_int64_chunk_from(7, 2)).unwrap();
        if early_close {
            assert!(source.finish_producer());
        }
        let growth = Rc::new(Cell::new(Some(
            state.query_memory().unwrap().memory_context().growth(),
        )));
        BUFFERED.set(Some(Box::new({
            let growth = growth.clone();
            let transport = transport.clone();
            move |sink| {
                assert_eq!(sink.held.len(), usize::from(eager));
                assert_eq!(sink.send_buffer.snapshot().0, 0);
                assert!(transport.demands().is_empty());
                let mut held = growth.take().unwrap();
                held.set_bytes(1 << 20).unwrap();
                growth.set(Some(held));
            }
        })));
        if !early_close {
            assert_eq!(
                run(&mut driver),
                DriverState::Blocked(BlockedReason::Memory)
            );
            assert!(pool.is_full());
            assert_eq!(transport.demands().len(), usize::from(eager));
            assert_eq!(output.snapshot().0 > 0, eager);
            if abort {
                driver.finish_with_state(DriverState::Canceled);
                assert!(poll_driver_exit(&mut driver).is_ready());
                assert_eq!(output.snapshot().0, 0);
                assert!(transport.take_ends().is_empty());
                assert!(transport.frames().is_empty());
                runtime.shutdown_driver_execution().unwrap();
                continue;
            }
            let (wake, generation, _) = driver.blocked_observable_snapshot().unwrap();
            assert!(source.finish_producer());
            assert_ne!(generation, wake.generation());
        }
        assert_eq!(run(&mut driver), DriverState::Finished);
        assert_leaving_with_tail(&mut driver);
        assert!(pool.is_full());
        assert!(output.snapshot().0 > 0);
        assert!(transport.frames().is_empty());
        grant_tail(&mut driver, &transport);
        assert_eq!(output.snapshot().0, 0);
        assert!(pool.is_full());
        assert_output(&fixture, &[41], &[&[7, 8]]);
        drop(growth);
        pump.dispatch();
        runtime.shutdown_driver_execution().unwrap();
    }
}

#[test]
fn saturated_output_observes_eof_without_taking_the_next_source_batch() {
    for more in [false, true] {
        let fixture = Fixture::new();
        let output = buffer(1);
        let transport = fixture.transport();
        transport.withhold_grants();
        let factory = branch(
            &fixture,
            41,
            &output,
            true,
            ExchangeDeliveryRequirement::DemandDriven,
        );
        let (mut driver, source) = driver(&fixture.state(), factory.create(1, 0));
        source.accept(typed_int64_chunk_from(7, 2)).unwrap();
        assert!(matches!(run(&mut driver), DriverState::Blocked(_)));
        assert!(output.snapshot().0 > 1);
        let (wake, generation, _) = driver.blocked_observable_snapshot().unwrap();
        if more {
            source.accept(typed_int64_chunk_from(9, 1)).unwrap();
        }
        assert!(source.finish_producer());
        assert_ne!(wake.generation(), generation);
        let state = run(&mut driver);
        assert_eq!(source.stats_snapshot().partitions[0].popped_chunks, 1);
        if more {
            assert_eq!(state, DriverState::Blocked(BlockedReason::OutputFull));
            assert!(transport.take_ends().is_empty());
            transport.grant_pending();
            assert_eq!(run(&mut driver), DriverState::Finished);
            assert!(poll_driver_exit(&mut driver).is_ready());
        } else {
            assert_eq!(state, DriverState::Finished);
            assert_leaving_with_tail(&mut driver);
            grant_tail(&mut driver, &transport);
        }
        if more {
            assert_output(&fixture, &[41], &[&[7, 8], &[9]]);
        } else {
            assert_output(&fixture, &[41], &[&[7, 8]]);
        }
    }
}

#[test]
fn multicast_continues_one_parent_under_pressure_but_never_pulls_the_next() {
    // The first stream obtains custody either before or after the second
    // branch registers. With a roomy output no custody is needed at all.
    for (full, grant_early, withdraw) in [
        (false, false, false),
        (true, true, false),
        (true, false, false),
        (true, false, true),
    ] {
        let (runtime, manager, pump) = component_worker_runtime(test_execution_function_set());
        let (fixture, _owner) = Fixture::with_runtime(runtime.clone());
        let state = fixture.state().with_test_query_memory();
        let pool = manager.pool_handle().unwrap();
        let capacity = pool.capacity_bytes();
        pool.publish_capacity_bytes(1 << 20);
        let output = if full {
            buffer(1)
        } else {
            runtime.new_exchange_send_buffer()
        };
        let multicast = |id| {
            branch(
                &fixture,
                id,
                &output,
                true,
                ExchangeDeliveryRequirement::DemandDriven,
            )
            .for_multicast_branch()
        };
        let a = multicast(41);
        let b = multicast(42);
        let b_gates = b.edge_gates.clone().unwrap();
        let factory = CompiledMulticastFactory::new(vec![Box::new(a), Box::new(b)]);
        let (mut driver, source) = driver(&state, factory.create(1, 0));
        let transport = fixture.transport();
        transport.withhold_grants();
        source.accept(typed_int64_chunk_from(7, 2)).unwrap();
        source.accept(typed_int64_chunk_from(9, 1)).unwrap();
        assert!(source.finish_producer());
        let growth = Rc::new(Cell::new(Some(
            state.query_memory().unwrap().memory_context().growth(),
        )));
        PUBLISHED.set(Some(Box::new({
            let growth = growth.clone();
            let transport = transport.clone();
            move |sink| {
                let stream = sink.groups().streams[0].stream;
                assert_eq!(stream.destination().task_id().get(), 41);
                assert_eq!(transport.demands().len(), 1);
                let mut held = growth.take().unwrap();
                held.set_bytes(1 << 20).unwrap();
                growth.set(Some(held));
                if grant_early {
                    transport.grant_stream(stream);
                }
            }
        })));
        assert_eq!(
            run(&mut driver),
            DriverState::Blocked(BlockedReason::Memory)
        );
        assert!(pool.is_full());
        assert_eq!(source.stats_snapshot().partitions[0].popped_chunks, 1);
        if full && !grant_early {
            let demands = transport.demands();
            assert_eq!(
                demands.len(),
                1,
                "B still owes its copy of the original parent"
            );
            let (wake, generation, _) = driver.blocked_observable_snapshot().unwrap();
            if withdraw {
                assert!(
                    b_gates
                        .close_destination_normally(ExchangeDestinationKey::new(
                            fixture.destination_task(42),
                            1
                        ))
                        .unwrap()
                );
            } else {
                transport.grant_stream(demands[0].stream);
            }
            assert_ne!(wake.generation(), generation);
            assert_eq!(
                run(&mut driver),
                DriverState::Blocked(BlockedReason::Memory)
            );
        }
        assert_eq!(transport.demands().len(), if withdraw { 1 } else { 2 });
        assert_eq!(transport.frames().len(), usize::from(full && !withdraw));
        assert!(pool.is_full());
        transport.grant_pending();
        assert_eq!(output.snapshot().0, 0);
        assert_eq!(
            run(&mut driver),
            DriverState::Blocked(BlockedReason::Memory)
        );
        assert_eq!(source.stats_snapshot().partitions[0].popped_chunks, 1);
        pool.publish_capacity_bytes(capacity);
        pump.dispatch();
        assert_eq!(run(&mut driver), DriverState::Finished);
        assert!(poll_driver_exit(&mut driver).is_ready());
        assert_output(
            &fixture,
            if withdraw { &[41] } else { &[41, 42] },
            &[&[7, 8], &[9]],
        );
        runtime.shutdown_driver_execution().unwrap();
    }
}

fn with_step<T>(state: &RuntimeState, action: impl FnOnce(&mut DriverStep<'_>) -> T) -> T {
    let mut turn = DriverTurn::new(NonZeroU64::MIN);
    action(&mut DriverStep::new(
        &state.error_state(),
        &mut turn,
        &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
    ))
}

#[test]
fn unaccepted_encoding_releases_only_its_bytes_and_wakes_only_on_reopening() {
    for remains_full in [false, true] {
        let fixture = Fixture::new();
        let mut producer = make_test_operator(&fixture);
        let mut waiting = make_test_operator(&fixture);
        let output = buffer(10);
        producer.send_buffer = output.clone();
        waiting.send_buffer = output.clone();
        for (id, op) in [(41, &mut producer), (42, &mut waiting)] {
            gate_destinations(op, vec![destination_with_task_id(&fixture, id)]);
            prepare_test_operator(&fixture, op);
            open_edges(op, &[edge_id(1)]);
        }
        push_batch(&mut waiting, &fixture, typed_int64_chunk_from(7, 2));
        let mut base = ExchangeRetainedPayload::new(vec![1; 9]);
        assert!(base.charge_send_buffer(&output));
        assert!(waiting.held_can_publish(0));
        // The step ends before claiming the already sealed Arrow batch.
        with_step(&fixture.state(), |step| {
            let limit = step.pages().rows();
            step.step_work().take(limit, limit);
            waiting.flush_held(step).unwrap();
        });
        assert_eq!(waiting.held.len(), 1);
        assert_eq!(output.snapshot(), (9, 10));
        assert!(producer.input_admissible());
        let EncodedBatch::Ready(payload) = producer.encode_batch(&typed_int64_chunk(1)).unwrap()
        else {
            panic!("one row must fit");
        };
        let mut concurrent = ExchangeRetainedPayload::new(vec![2]);
        if remains_full {
            assert!(concurrent.charge_send_buffer(&output));
        }
        let before = 9 + usize::from(remains_full);
        let expected = before + payload.payload.bytes().len();
        let NextStep::Wait(wait) = waiting.next_work(waiting.send_observable.generation()) else {
            panic!("the other publication filled the buffer");
        };
        for _ in 0..3 {
            advance(&mut waiting, &fixture);
            assert_eq!(output.snapshot().0, expected);
            assert!(!wait.is_ready());
        }
        assert!(
            producer
                .edge_gates
                .as_ref()
                .unwrap()
                .close_destination_normally(ExchangeDestinationKey::new(
                    fixture.destination_task(41),
                    1
                ),)
                .unwrap()
        );
        let route = producer.groups().streams[0];
        assert!(matches!(
            producer.publish_payload(route, &payload).unwrap(),
            GroupPublication::Withdrawn
        ));
        drop(payload);
        assert_eq!(output.snapshot().0, before);
        assert_eq!(wait.is_ready(), !remains_full);
        if remains_full {
            advance(&mut waiting, &fixture);
            assert_eq!(waiting.held.len(), 1);
            drop(concurrent);
            assert!(wait.is_ready());
        }
        advance(&mut waiting, &fixture);
        assert_eq!(output.snapshot().0, 9);
        assert!(waiting.held.is_empty());
        drop(base);
        finish_without_wait(&mut waiting, &fixture);
        assert_output(&fixture, &[42], &[&[7, 8]]);
    }
}

fn replacement(value: i64) -> Chunk {
    use novarocks_scalar_types::FunctionValueType;
    crate::exec::chunk::typed_fixture::columns(
        &["v", "effect"],
        &[SlotId::new(1), SlotId::new(2)],
        &[
            FunctionValueType::new(DataType::Int64, false),
            FunctionValueType::new(DataType::Int8, false),
        ],
        vec![
            Arc::new(arrow::array::Int64Array::from(vec![value])),
            Arc::new(arrow::array::Int8Array::from(vec![2])),
        ],
        1,
    )
}

#[test]
fn writer_router_rechecks_cached_demand_before_the_pull_and_the_parent_transfer() {
    use crate::exec::operators::{
        compiled_change_router::CompiledChangeRouterFactory,
        logical_change_summary::{
            SummarySourceOperatorFactory, TaskSummaryState, tests::summary_layout,
        },
    };
    use novarocks_connector_types::ConnectorRowMutationEffect;
    use novarocks_local_program::StaticRouterRoute;

    for already_accepted in [false, true] {
        let fixture = Fixture::new();
        let state = fixture.state();
        let transport = fixture.transport();
        transport.withhold_grants();
        let output = buffer(1);
        let summary =
            TaskSummaryState::new(novarocks_result_types::SummaryKind::WriteCounts, 2).unwrap();
        let factory = CompiledChangeRouterFactory::new(
            SlotId::new(2),
            (0..2)
                .map(|branch| StaticRouterRoute {
                    when_true: None,
                    branch,
                    accepted_effects: Arc::from([ConnectorRowMutationEffect::Replace]),
                })
                .collect::<Vec<_>>()
                .into(),
            [41, 42]
                .map(|id| {
                    Arc::new(branch(
                        &fixture,
                        id,
                        &output,
                        true,
                        ExchangeDeliveryRequirement::MustDrain,
                    )) as Arc<dyn OperatorFactory>
                })
                .into(),
            Some(summary.clone()),
        )
        .unwrap();
        factory.bind_pipeline_dop(2).unwrap();
        let mut first = factory.create(2, 0);
        let mut second = factory.create(2, 1);
        prepare(first.as_mut(), &state);
        prepare(second.as_mut(), &state);
        let mut a = TestDriver::new(first.as_mut(), &state);
        let mut b = TestDriver::new(second.as_mut(), &state);
        for producer in [&mut a, &mut b] {
            assert!(matches!(
                producer.advance_to_boundary().unwrap().next,
                NextStep::NeedInput
            ));
        }
        a.accept_without_output(replacement(11)).unwrap();
        if already_accepted {
            b.accept_without_output(replacement(13)).unwrap();
        }
        assert!(matches!(
            a.advance_to_boundary().unwrap().next,
            NextStep::Wait(_)
        ));
        assert!(output.snapshot().0 > 1);
        let deferred = if already_accepted {
            assert!(matches!(
                b.advance_to_boundary().unwrap().next,
                NextStep::Wait(_)
            ));
            None
        } else {
            // Refresh the parent's generation without advancing its cached
            // NeedInput children. Both possible entry points must still wait.
            assert!(matches!(
                b.advance_to_boundary().unwrap().next,
                NextStep::NeedInput
            ));
            let UpstreamPull::Wait(wait) =
                with_step(&state, |step| b.operator_mut().reserve_upstream(step)).unwrap()
            else {
                panic!("a new source pull would overrun the full shared output")
            };
            assert!(!wait.is_ready());
            let InputResult::Deferred {
                input,
                next: AdmissionNext::Wait(wait),
            } = b.try_push(RawInput::for_test(replacement(13)))
            else {
                panic!("a stale parent demand must leave the raw batch with the edge")
            };
            assert!(!wait.is_ready());
            Some((input, wait))
        };
        assert_eq!(transport.demands().len(), 1);
        transport.grant_pending();
        assert!(matches!(
            a.advance_to_boundary().unwrap().next,
            NextStep::NeedInput
        ));
        if let Some((input, wait)) = deferred {
            assert!(wait.is_ready());
            assert!(matches!(
                b.advance_to_boundary().unwrap().next,
                NextStep::NeedInput
            ));
            assert!(matches!(b.try_push(input), InputResult::Accepted(Ok(_))));
        }
        assert!(matches!(
            b.advance_to_boundary().unwrap().next,
            NextStep::NeedInput
        ));
        for producer in [&mut a, &mut b] {
            producer.signal_eos().unwrap();
            producer.collect_until_finished().unwrap();
        }
        assert_output(&fixture, &[41, 42], &[&[11], &[13]]);
        let mut source = SummarySourceOperatorFactory::new(summary, summary_layout())
            .unwrap()
            .create(1, 0);
        prepare(source.as_mut(), &state);
        let counts = source.drive_for_test(&state).unwrap().output.unwrap();
        let values = counts
            .columns()
            .iter()
            .map(|a| {
                a.as_any()
                    .downcast_ref::<arrow::array::Int64Array>()
                    .unwrap()
                    .value(0)
            })
            .collect::<Vec<_>>();
        assert_eq!(values, [0, 2, 0]);
    }
}

#[cfg(novarocks_dev_controls)]
#[test]
fn pressure_events_distinguish_stream_custody_from_unpublished_bytes() {
    #[derive(Debug, Default)]
    struct Events(Mutex<Vec<String>>);
    impl crate::runtime::exchange::TestEventObserver for Events {
        fn is_active(&self) -> bool {
            true
        }
        fn observe(&self, event: &str) {
            self.0.lock().unwrap().push(event.to_owned());
        }
    }
    let fixture = Fixture::new();
    let events = Arc::new(Events::default());
    let state = fixture
        .state()
        .with_exchange_test_observer(Some(events.clone()));
    let output = buffer(1);
    let factory = branch(
        &fixture,
        41,
        &output,
        true,
        ExchangeDeliveryRequirement::DemandDriven,
    );
    let mut sink = factory.create(1, 0);
    prepare(sink.as_mut(), &state);
    let mut driver = TestDriver::new(sink.as_mut(), &state);
    let mut staged = ExchangeRetainedPayload::new(vec![0; 3]);
    assert!(staged.charge_send_buffer(&output));
    let wait = driver.operator().upstream_wait().unwrap().unwrap();
    drop(staged);
    assert!(wait.is_ready());
    fixture.transport().withhold_grants();
    driver.input_without_output(typed_int64_chunk(1)).unwrap();
    let wait = driver.operator().upstream_wait().unwrap().unwrap();
    fixture.transport().grant_pending();
    assert!(wait.is_ready());
    driver.signal_eos().unwrap();
    driver.collect_until_finished().unwrap();
    let events = events.0.lock().unwrap();
    let pressure = events
        .iter()
        .filter(|entry| entry.starts_with(novarocks_observation_markers::EXCHANGE_SEND_PRESSURE))
        .collect::<Vec<_>>();
    assert_eq!(pressure.len(), 4);
    for (event, name) in
        pressure
            .iter()
            .zip(["input_wait", "unpublished", "input_wait", "released"])
    {
        assert!(event.contains(&format!(" event={name} ")));
        assert!(event.contains(" task_key=1:100000001 output=1:200000029 node_id=1 "));
        assert!(event.contains(" watermark_bytes=1"));
    }
    assert!(pressure[0].contains(" retained_bytes=3 "));
    assert!(pressure[1].contains(" retained_bytes=0 "));
    assert!(pressure[3].contains(" retained_bytes=0 "));
}

#[test]
fn a_sealed_tail_waits_for_the_first_unit_then_publishes_while_the_pool_stays_full() {
    let (runtime, manager, _pump) = component_worker_runtime(test_execution_function_set());
    let (fixture, _owner) = Fixture::with_runtime(runtime.clone());
    let state = fixture.state().with_test_query_memory();
    let pool = manager.pool_handle().unwrap();
    pool.publish_capacity_bytes(1 << 20);
    let output = buffer(1);
    let mut factory = branch(
        &fixture,
        41,
        &output,
        false,
        ExchangeDeliveryRequirement::DemandDriven,
    );
    factory.output_policy.policy.max_rows = std::num::NonZeroU32::new(2).unwrap();
    let (mut driver, source) = driver(&state, factory.create(1, 0));
    let transport = fixture.transport();
    transport.withhold_grants();
    source.accept(typed_int64_chunk_from(11, 3)).unwrap();
    assert!(source.finish_producer());
    let growth = Rc::new(Cell::new(Some(
        state.query_memory().unwrap().memory_context().growth(),
    )));
    BUFFERED.set(Some(Box::new({
        let growth = growth.clone();
        move |sink| {
            assert_eq!(sink.held.len(), 1);
            let mut held = growth.take().unwrap();
            held.set_bytes(1 << 20).unwrap();
            growth.set(Some(held));
        }
    })));
    assert_eq!(
        run(&mut driver),
        DriverState::Blocked(BlockedReason::Memory)
    );
    let demands = transport.demands();
    assert_eq!(demands.len(), 1);
    assert!(pool.is_full());
    let (wake, generation, _) = driver.blocked_observable_snapshot().unwrap();
    transport.grant_stream(demands[0].stream);
    assert_ne!(generation, wake.generation());
    assert_eq!(output.snapshot().0, 0);
    assert_eq!(run(&mut driver), DriverState::Finished);
    assert_leaving_with_tail(&mut driver);
    assert_eq!(transport.demands().len(), 2);
    assert!(transport.take_ends().is_empty());
    assert!(output.snapshot().0 > 1);
    assert!(pool.is_full());
    grant_tail(&mut driver, &transport);
    assert!(pool.is_full());
    assert_output(&fixture, &[41], &[&[11, 12], &[13]]);
    runtime.shutdown_driver_execution().unwrap();
}

#[test]
fn a_batch_of_known_oversize_is_never_encoded_whole() {
    use novarocks_scalar_types::{FunctionValueType, ValueTypeStorageLifetime};
    const MIB: usize = 1024 * 1024;
    const ROWS: usize = 16;
    let pure = ValueTypeStorageLifetime::pure();
    let slot = ChunkSlotSchema::try_new_typed(
        SlotId::new(1),
        Arc::new(Field::new("v", DataType::Binary, false)),
        FunctionValueType::new(DataType::Binary, false)
            .typed_binding()
            .clone(),
        None,
        pure.clone(),
    )
    .unwrap();
    let schema = Arc::new(ChunkSchema::try_new_typed(vec![slot], pure).unwrap());
    let values: Vec<_> = (0..ROWS).map(|row| vec![row as u8; MIB]).collect();
    let chunk = Chunk::try_new_typed_with_columns_observed::<ExecutionFailure, _>(
        schema,
        vec![Arc::new(BinaryArray::from_iter_values(&values))],
        ROWS,
        |_| Ok(()),
    )
    .unwrap();

    let fixture = Fixture::new();
    let mut sink = prepared_nested_destination(&fixture, &chunk);
    let probe = crate::runtime::layout_probe::LayoutProbe::new("oversized exchange batch");
    let factory =
        crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            probe.clone(),
            sink.error_state.as_ref().unwrap().clone(),
        )
        .unwrap();
    sink.set_construction_factory(factory);
    // Room for one unit of the encoded target, not for the 16 MiB batch.
    probe.reject_above(probe.current() + (2 * ENCODED_BATCH_TARGET) as i64);
    push_batch(&mut sink, &fixture, chunk);
    advance(&mut sink, &fixture);

    let sizes: Vec<_> = fixture
        .transport()
        .frames()
        .iter()
        .flat_map(|frame| &frame.receiver.units)
        .map(|unit| unit.payload.len())
        .collect();
    assert_eq!(sizes.len(), ROWS);
    assert!(sizes.iter().all(|&size| size > MIB && size < 2 * MIB));
}
