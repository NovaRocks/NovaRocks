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

//! Exercise private queue state, producer lifetimes and driver wait generations.

fn install_actual_creator(
    operator: &mut dyn crate::exec::pipeline::operator::Operator,
    state: &RuntimeState,
) {
    operator.set_construction_factory(
        crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            crate::runtime::layout_probe::LayoutProbe::new("local exchange fixture construction"),
            state.error_state(),
        ).unwrap(),
    );
}

use std::sync::Arc;

use arrow::array::Int32Array;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use crate::exec::chunk::Chunk;
use crate::exec::operators::local_exchange::LocalExchangePartitionSpec;
use crate::exec::operators::{
    LocalExchangeSinkOperatorFactory, LocalExchangeSourceOperatorFactory,
};
use crate::exec::pipeline::operator::ExitReason;
use crate::exec::pipeline::operator_exit::test_support::{ExitProbe, exit_now, poll_driver_exit};
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::runtime::runtime_state::RuntimeState;
use novarocks_failure_types::FailureProjection;
use novarocks_local_program::SlotId;

use crate::exec::operators::local_exchange::LocalExchange;

fn retained(values: &[i32]) -> usize {
    chunk_of(values).estimated_bytes()
        + size_of::<crate::exec::pipeline::chunk_buffer_memory_manager::QueuedChunk>()
}

fn chunk_of(values: &[i32]) -> Chunk {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
    let array = Arc::new(Int32Array::from(values.to_vec())) as arrow::array::ArrayRef;
    let batch = RecordBatch::try_new(schema, vec![array]).expect("record batch");
    crate::exec::chunk::typed_fixture::chunk(
        batch,
        &[SlotId::new(1)],
        &[novarocks_scalar_types::FunctionValueType::new(
            DataType::Int32,
            false,
        )],
    )
}

#[test]
fn local_exchange_forwards_chunks() {
    let rt = RuntimeState::default();
    let local_exchange = LocalExchange::new_handoff(1, 1, retained(&[1]) + retained(&[2]));
    let sink_factory = LocalExchangeSinkOperatorFactory::new(-1, Arc::clone(&local_exchange));
    let source_factory =
        LocalExchangeSourceOperatorFactory::new(-1, 1, Arc::clone(&local_exchange));

    let mut sink = sink_factory.create(1, 0);
    install_actual_creator(sink.as_mut(), &rt);
    let mut source = source_factory.create(1, 0);

    let c1 = chunk_of(&[1]);
    let c2 = chunk_of(&[2]);

    push_chunk(&mut sink, &rt, c1);

    push_chunk(&mut sink, &rt, c2);

    finish_sink(&mut sink, &rt);

    let out1 = pull(&mut source, &rt).expect("chunk1");
    assert_eq!(out1.len(), 1);

    let out2 = pull(&mut source, &rt).expect("chunk2");
    assert_eq!(out2.len(), 1);

    let out3 = pull(&mut source, &rt);
    assert!(out3.is_none());
}

fn source_step(
    source: &mut Box<dyn crate::exec::pipeline::operator::Operator>,
    rt: &RuntimeState,
) -> crate::exec::pipeline::step::StepResult {
    use crate::exec::pipeline::driver_step::{DriverStep, DriverTurn};
    let control = rt.error_state();
    let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
    source
        .as_mut()
        .drive(&mut DriverStep::new(
            &control,
            &mut work,
            &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
        ))
        .expect("source work")
}

fn pull(
    source: &mut Box<dyn crate::exec::pipeline::operator::Operator>,
    rt: &RuntimeState,
) -> Option<Chunk> {
    source_step(source, rt).output
}

fn push(
    sink: &mut Box<dyn crate::exec::pipeline::operator::Operator>,
    rt: &RuntimeState,
    values: &[i32],
) {
    push_chunk(sink, rt, chunk_of(values));
}
fn push_chunk(
    sink: &mut Box<dyn crate::exec::pipeline::operator::Operator>,
    rt: &RuntimeState,
    chunk: Chunk,
) {
    use crate::exec::pipeline::{
        driver_step::{DriverStep, DriverTurn},
        input::RawInput,
        step::InputResult,
    };
    sink.bind_runtime_state(rt).expect("install queue binding");
    let control = rt.error_state();
    let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
    let mut value_conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut ctx = DriverStep::new(&control, &mut work, &mut value_conversions);
    assert!(matches!(
        sink.as_mut().try_push(&mut ctx, RawInput::for_test(chunk)),
        InputResult::Accepted(Ok(_))
    ));
    let step = sink
        .as_mut()
        .drive(&mut ctx)
        .expect("enqueue accepted input");
    assert!(step.output.is_none());
}
fn finish_sink(sink: &mut Box<dyn crate::exec::pipeline::operator::Operator>, rt: &RuntimeState) {
    use crate::exec::pipeline::{
        driver_step::{DriverStep, DriverTurn},
        step::NextStep,
    };
    let control = rt.error_state();
    let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
    let mut value_conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut ctx = DriverStep::new(&control, &mut work, &mut value_conversions);
    sink.as_mut().finish(&mut ctx).unwrap();
    let step = sink.as_mut().drive(&mut ctx).unwrap();
    assert!(step.output.is_none());
    assert!(matches!(step.next, NextStep::Finished));
}
fn poll_control(sink: &mut Box<dyn crate::exec::pipeline::operator::Operator>, rt: &RuntimeState) {
    use crate::exec::pipeline::driver_step::{DriverStep, DriverTurn};
    let control = rt.error_state();
    let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
    sink.as_mut()
        .poll_control(&mut DriverStep::new(
            &control,
            &mut work,
            &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
        ))
        .unwrap();
}
fn reject_after_withdrawal(
    sink: &mut Box<dyn crate::exec::pipeline::operator::Operator>,
    rt: &RuntimeState,
    chunk: Chunk,
) {
    use crate::exec::pipeline::{
        driver_step::{DriverStep, DriverTurn},
        input::RawInput,
        step::InputResult,
    };
    let original = chunk.columns()[0].clone();
    let control = rt.error_state();
    let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
    match sink.as_mut().try_push(
        &mut DriverStep::new(
            &control,
            &mut work,
            &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
        ),
        RawInput::for_test(chunk),
    ) {
        InputResult::Rejected { input, failure } => {
            assert!(Arc::ptr_eq(
                &original,
                &input.original_for_test().columns()[0]
            ));
            assert_eq!(failure.failure_fact().reason().code(), 27);
        }
        _ => panic!("finished receiver must reject the same raw input"),
    }
}

fn first_value(chunk: &Chunk) -> i32 {
    chunk.columns()[0]
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("int32 column")
        .value(0)
}

#[test]
fn full_queue_defers_the_same_raw_input_until_capacity_changes() {
    use crate::exec::pipeline::{
        driver_step::{DriverStep, DriverTurn},
        input::RawInput,
        step::{AdmissionNext, InputResult, NextStep},
    };
    let rt = RuntimeState::default();
    let local_exchange = LocalExchange::new_handoff(1, 1, 1);
    let mut sink = LocalExchangeSinkOperatorFactory::new(-1, local_exchange.clone()).create(1, 0);
    install_actual_creator(sink.as_mut(), &rt);
    let mut source =
        LocalExchangeSourceOperatorFactory::new(-1, 1, local_exchange.clone()).create(1, 0);
    push(&mut sink, &rt, &[7]);
    let tracker = crate::runtime::layout_probe::LayoutProbe::new("deferred raw input");
    let mut chunk = chunk_of(&[8, 9]);
    chunk.attach_test_source(&tracker);
    let original = chunk.columns()[0].clone();
    let bytes = tracker.current();
    let control = rt.error_state();
    let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
    let mut value_conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut ctx = DriverStep::new(&control, &mut work, &mut value_conversions);
    let mut raw = RawInput::for_test(chunk);
    let mut observed = None;
    for _ in 0..2 {
        raw = match sink.as_mut().try_push(&mut ctx, raw) {
            InputResult::Deferred {
                input,
                next: AdmissionNext::Wait(wait),
            } => {
                assert!(Arc::ptr_eq(
                    &original,
                    &input.original_for_test().columns()[0]
                ));
                assert!(Arc::ptr_eq(
                    &wait.observable,
                    &local_exchange.sink_observable()
                ));
                if let Some(generation) = observed {
                    assert_eq!(wait.observed_generation, generation);
                }
                observed = Some(wait.observed_generation);
                input
            }
            _ => panic!("full queue must refuse before preparation"),
        };
        assert_eq!(
            tracker.current(),
            bytes,
            "refusal preserves edge responsibility"
        );
    }
    assert_eq!(first_value(&pull(&mut source, &rt).unwrap()), 7);
    assert!(matches!(
        sink.as_mut().try_push(&mut ctx, raw),
        InputResult::Accepted(Ok(_))
    ));
    let step = sink.as_mut().drive(&mut ctx).unwrap();
    assert!(step.output.is_none());
    assert!(matches!(step.next, NextStep::NeedInput));
    assert_eq!(step.committed_rows, 2);
    let output = pull(&mut source, &rt).unwrap();
    assert!(Arc::ptr_eq(&original, &output.columns()[0]));
    assert_eq!(output.len(), 2);
    drop(original);
    drop(output);
    assert_eq!(tracker.current(), 0);
    finish_sink(&mut sink, &rt);
    assert!(matches!(
        source_step(&mut source, &rt).next,
        NextStep::Finished
    ));
}

#[test]
fn handoff_reaches_the_shared_byte_watermark_and_wakes_on_pop() {
    let rt = RuntimeState::default();
    let local_exchange = LocalExchange::new_handoff(1, 3, retained(&[1]) + retained(&[2, 3]));
    let mut sink =
        LocalExchangeSinkOperatorFactory::new(-1, Arc::clone(&local_exchange)).create(1, 0);
    install_actual_creator(sink.as_mut(), &rt);
    let mut source =
        LocalExchangeSourceOperatorFactory::new(-1, 1, Arc::clone(&local_exchange)).create(3, 0);

    assert!(local_exchange.need_input());
    push(&mut sink, &rt, &[1]);
    assert!(
        local_exchange.need_input(),
        "the first publication leaves room for a second batch"
    );
    push(&mut sink, &rt, &[2, 3]);
    assert!(
        !local_exchange.need_input(),
        "the two original publications exactly reach the shared watermark"
    );

    let capacity = local_exchange.sink_observable();
    let before = capacity.generation();
    assert!(pull(&mut source, &rt).is_some());
    assert!(local_exchange.need_input());
    assert!(
        capacity.generation() > before,
        "crossing below the watermark wakes a blocked producer"
    );
}

#[test]
fn handoff_consumers_share_one_queue_and_take_each_chunk_once() {
    let rt = RuntimeState::default();
    let local_exchange = LocalExchange::new_handoff(1, 3, 1 << 20);
    let sink_factory = LocalExchangeSinkOperatorFactory::new(-1, Arc::clone(&local_exchange));
    let source_factory =
        LocalExchangeSourceOperatorFactory::new(-1, 1, Arc::clone(&local_exchange));
    let mut sink = sink_factory.create(1, 0);
    install_actual_creator(sink.as_mut(), &rt);
    let mut consumers = (0..3)
        .map(|index| source_factory.create(3, index))
        .collect::<Vec<_>>();
    for value in 0..6 {
        push(&mut sink, &rt, &[value]);
    }
    finish_sink(&mut sink, &rt);

    // Consumer 2 takes everything while the others are idle: no chunk is
    // reserved for a consumer that is not running.
    let mut taken = Vec::new();
    while let Some(chunk) = pull(&mut consumers[2], &rt) {
        taken.push(first_value(&chunk));
    }
    assert_eq!(taken, vec![0, 1, 2, 3, 4, 5]);
    for consumer in &mut consumers {
        assert!(pull(consumer, &rt).is_none());
        assert!(
            matches!(
                source_step(consumer, &rt).next,
                crate::exec::pipeline::step::NextStep::Finished
            ),
            "an empty queue with no producer is end of stream"
        );
    }
}

#[test]
fn racing_handoff_consumers_neither_duplicate_nor_lose_chunks() {
    const CHUNKS: i32 = 2_000;
    let rt = RuntimeState::default();
    let local_exchange = LocalExchange::new_handoff(1, 3, 2 * retained(&[1]));
    let sink_factory = LocalExchangeSinkOperatorFactory::new(-1, Arc::clone(&local_exchange));
    let source_factory =
        LocalExchangeSourceOperatorFactory::new(-1, 1, Arc::clone(&local_exchange));
    let mut sink = sink_factory.create(1, 0);
    install_actual_creator(sink.as_mut(), &rt);
    let consumers = (0..3)
        .map(|index| source_factory.create(3, index))
        .collect::<Vec<_>>();

    let mut taken = std::thread::scope(|scope| {
        let rt = &rt;
        let readers = consumers
            .into_iter()
            .map(|mut consumer| {
                scope.spawn(move || {
                    let mut values = Vec::new();
                    loop {
                        let step = source_step(&mut consumer, rt);
                        if let Some(chunk) = step.output {
                            values.push(first_value(&chunk));
                        }
                        if matches!(step.next, crate::exec::pipeline::step::NextStep::Finished) {
                            return values;
                        }
                        std::thread::yield_now();
                    }
                })
            })
            .collect::<Vec<_>>();
        for value in 0..CHUNKS {
            while !local_exchange.need_input() {
                std::thread::yield_now();
            }
            push(&mut sink, rt, &[value]);
        }
        finish_sink(&mut sink, rt);
        readers
            .into_iter()
            .flat_map(|reader| reader.join().expect("consumer thread"))
            .collect::<Vec<_>>()
    });

    taken.sort_unstable();
    assert_eq!(taken, (0..CHUNKS).collect::<Vec<_>>());
}

#[test]
fn buffered_queue_wakes_on_push_capacity_recovery_and_last_producer_eos() {
    let rt = RuntimeState::default();
    let local_exchange = LocalExchange::with_watermark(1, 2, LocalExchangePartitionSpec::Single, 1);
    let sink_factory = LocalExchangeSinkOperatorFactory::new(-1, Arc::clone(&local_exchange));
    let mut first = sink_factory.create(2, 0);
    install_actual_creator(first.as_mut(), &rt);
    let mut second = sink_factory.create(2, 1);
    install_actual_creator(second.as_mut(), &rt);
    let mut source =
        LocalExchangeSourceOperatorFactory::new(-1, 1, Arc::clone(&local_exchange)).create(1, 0);
    let readable = local_exchange.source_observable(0);
    let writable = local_exchange.sink_observable();
    let before_push = readable.generation();
    let idle = source_step(&mut source, &rt);
    assert!(idle.output.is_none());
    assert!(matches!(
        idle.next,
        crate::exec::pipeline::step::NextStep::Wait(_)
    ));
    push(&mut first, &rt, &[7]);
    assert!(readable.generation() > before_push);
    assert!(!local_exchange.need_input());
    assert!(!local_exchange.need_input());

    let before_pop = writable.generation();
    assert_eq!(
        first_value(&pull(&mut source, &rt).expect("queued chunk")),
        7
    );
    assert!(writable.generation() > before_pop);
    assert!(local_exchange.need_input());
    assert!(local_exchange.need_input());
    finish_sink(&mut first, &rt);
    let idle = source_step(&mut source, &rt);
    assert!(idle.output.is_none());
    assert!(matches!(
        idle.next,
        crate::exec::pipeline::step::NextStep::Wait(_)
    ));
    let before_eos = readable.generation();
    finish_sink(&mut second, &rt);
    assert!(readable.generation() > before_eos);
    let eos = source_step(&mut source, &rt);
    assert!(eos.output.is_none());
    assert!(matches!(
        eos.next,
        crate::exec::pipeline::step::NextStep::Finished
    ));
    assert!(matches!(
        source_step(&mut source, &rt).next,
        crate::exec::pipeline::step::NextStep::Finished
    ));
}

#[test]
fn cancelling_the_last_consumer_releases_partitioned_and_shared_queue_owners() {
    for handoff in [false, true] {
        let rt = RuntimeState::default();
        let local_exchange = if handoff {
            LocalExchange::new_handoff(1, 1, 1)
        } else {
            LocalExchange::with_watermark(1, 1, LocalExchangePartitionSpec::Single, 1)
        };
        let mut sink =
            LocalExchangeSinkOperatorFactory::new(-1, Arc::clone(&local_exchange)).create(1, 0);
        install_actual_creator(sink.as_mut(), &rt);
        let mut source =
            LocalExchangeSourceOperatorFactory::new(-1, 1, Arc::clone(&local_exchange))
                .create(1, 0);
        let tracker = crate::runtime::layout_probe::LayoutProbe::new("queued test input");
        let mut chunk = chunk_of(&[1, 2]);
        let array = Arc::downgrade(&chunk.columns()[0]);
        chunk.attach_test_source(&tracker);
        let input_bytes = tracker.current();
        assert!(input_bytes > 0);
        push_chunk(&mut sink, &rt, chunk);
        assert!(array.upgrade().is_some());
        assert_eq!(tracker.current(), input_bytes);
        assert!(!local_exchange.need_input());
        let writable = local_exchange.sink_observable();
        let closed = local_exchange.closed_observable();
        let before_writable = writable.generation();
        let before_closed = closed.generation();
        source.begin_exit(ExitReason::Canceled).unwrap();
        poll_control(&mut sink, &rt);
        assert!(matches!(
            source_step(&mut source, &rt).next,
            crate::exec::pipeline::step::NextStep::Finished
        ));
        assert!(matches!(
            source_step(&mut sink, &rt).next,
            crate::exec::pipeline::step::NextStep::Finished
        ));
        assert!(array.upgrade().is_none());
        assert_eq!(
            tracker.current(),
            0,
            "cancel releases the live input charge"
        );
        assert!(writable.generation() > before_writable);
        assert!(closed.generation() > before_closed);
        let after_closed = closed.generation();
        assert!(ExitProbe::new().poll(source.as_mut()).is_ready());
        assert_eq!(closed.generation(), after_closed);
        let late = chunk_of(&[3]);
        let late_array = Arc::downgrade(&late.columns()[0]);
        reject_after_withdrawal(&mut sink, &rt, late);
        assert!(late_array.upgrade().is_none());
        assert_eq!(
            local_exchange.partition_buffered_chunks(0).map(|(n, _)| n),
            Some(0)
        );
    }
}

#[test]
fn partial_consumer_close_keeps_the_shared_queue_for_the_others() {
    let rt = RuntimeState::default();
    let local_exchange = LocalExchange::new_handoff(1, 2, 1 << 20);
    let sink_factory = LocalExchangeSinkOperatorFactory::new(-1, Arc::clone(&local_exchange));
    let source_factory =
        LocalExchangeSourceOperatorFactory::new(-1, 1, Arc::clone(&local_exchange));
    let mut sink = sink_factory.create(1, 0);
    install_actual_creator(sink.as_mut(), &rt);
    let mut first = source_factory.create(2, 0);
    let mut second = source_factory.create(2, 1);
    push(&mut sink, &rt, &[7]);

    exit_now(first.as_mut(), ExitReason::DemandEnded).unwrap();
    assert!(!local_exchange.all_consumers_closed());
    assert!(!matches!(
        source_step(&mut sink, &rt).next,
        crate::exec::pipeline::step::NextStep::Finished
    ));
    assert!(local_exchange.need_input());
    let chunk = pull(&mut second, &rt).expect("the remaining consumer still reads");
    assert_eq!(first_value(&chunk), 7);
}

#[test]
fn last_consumer_close_finishes_producers_and_drops_the_queue() {
    let rt = RuntimeState::default();
    let local_exchange = LocalExchange::new_handoff(1, 2, 1 << 20);
    let sink_factory = LocalExchangeSinkOperatorFactory::new(-1, Arc::clone(&local_exchange));
    let source_factory =
        LocalExchangeSourceOperatorFactory::new(-1, 1, Arc::clone(&local_exchange));
    let mut sink = sink_factory.create(1, 0);
    install_actual_creator(sink.as_mut(), &rt);
    let mut first = source_factory.create(2, 0);
    let mut second = source_factory.create(2, 1);
    push(&mut sink, &rt, &[1]);
    push(&mut sink, &rt, &[2]);

    let early_finish = sink
        .as_ref()
        .control_observable()
        .expect("an open handoff sink exposes its early-finish observable");
    let before = early_finish.generation();
    exit_now(first.as_mut(), ExitReason::DemandEnded).unwrap();
    assert_eq!(
        early_finish.generation(),
        before,
        "one consumer is still reading"
    );
    exit_now(second.as_mut(), ExitReason::DemandEnded).unwrap();
    poll_control(&mut sink, &rt);

    assert!(local_exchange.all_consumers_closed());
    assert!(
        early_finish.generation() > before,
        "producers must be woken"
    );
    assert!(
        matches!(
            source_step(&mut sink, &rt).next,
            crate::exec::pipeline::step::NextStep::Finished
        ),
        "nothing a producer pushes can be read any more"
    );
    assert!(!local_exchange.need_input());
    assert_eq!(
        local_exchange
            .partition_buffered_chunks(0)
            .map(|(chunks, _)| chunks),
        Some(0)
    );
    // No new input is accepted after control withdrawal.
    reject_after_withdrawal(&mut sink, &rt, chunk_of(&[3]));
    assert_eq!(
        local_exchange
            .partition_buffered_chunks(0)
            .map(|(chunks, _)| chunks),
        Some(0)
    );
    assert_eq!(local_exchange.consumer_count(), 2);
}
#[test]
fn local_exchange_limit_zero_wakes_source_blocked_remote_driver() {
    use crate::exec::operators::exchange_source::ExchangeOperatorFactory;
    use crate::exec::operators::limit_operator::LimitOperatorFactory;
    use crate::exec::pipeline::driver::{Driver, DriverState};
    use crate::exec::pipeline::operator::BlockedReason;
    use crate::runtime::exchange::ExchangeKey;
    use crate::runtime::task::io::exchange::test_support::Fixture;
    use std::time::Duration;

    let fixture = Fixture::new();
    let local_exchange = LocalExchange::new(1, 1, LocalExchangePartitionSpec::Single);
    let sink = LocalExchangeSinkOperatorFactory::new(-1, Arc::clone(&local_exchange));
    let local_source = LocalExchangeSourceOperatorFactory::new(-1, 1, Arc::clone(&local_exchange));
    let id = novarocks_cluster_types::UniqueId::new(97001, 97002);
    let key = ExchangeKey {
        task: fixture.task(id),
        node_id: 97003,
    };
    let state = fixture.state(id);
    let layout = crate::exec::chunk::typed_fixture::layout(
        Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)])),
        &[SlotId::new(1)],
        &[novarocks_scalar_types::FunctionValueType::new(
            DataType::Int32,
            false,
        )],
    );
    let receiver = fixture.receiver(
        key,
        &[novarocks_cluster_types::UniqueId::new(97000, 1)],
        novarocks_execution_types::ExchangeInputOrder::Unordered,
        &layout,
    );
    let remote = ExchangeOperatorFactory::new_compiled(key.node_id, receiver);
    let (mut source, source_observable) = remote.create_source(0);
    source.prepare().expect("prepare remote source");
    source
        .bind_runtime_state(&state)
        .expect("bind remote source");
    let mut producer = Driver::new(
        0,
        vec![source, sink.create(1, 0)],
        None,
        Vec::new(),
        Arc::clone(&state),
        None,
    );
    assert_eq!(
        producer.process(Duration::from_secs(1)),
        DriverState::Blocked(BlockedReason::InputEmpty)
    );
    let (wait, generation, deadline) = producer.blocked_observable_snapshot().expect("input wait");
    assert!(
        deadline.is_none(),
        "remote receive waits have no idle deadline"
    );
    let (control_wait, control_generation) =
        producer.blocked_terminal_snapshot().expect("control wait");
    let source_observers = source_observable.num_observers();
    let sink_observers = local_exchange.sink_observable().num_observers();
    producer.set_ready();
    assert_eq!(
        producer.process(Duration::from_secs(1)),
        DriverState::Blocked(BlockedReason::InputEmpty)
    );
    let (same_wait, same_generation, _) = producer.blocked_observable_snapshot().unwrap();
    assert!(Arc::ptr_eq(&wait, &same_wait));
    assert_eq!(generation, same_generation);
    assert_eq!(source_observers, source_observable.num_observers());
    assert_eq!(
        sink_observers,
        local_exchange.sink_observable().num_observers()
    );
    drop(same_wait);
    let source_generation = source_observable.generation();
    let limit = LimitOperatorFactory::new(-1, Some(0), 0);
    let mut consumer = Driver::new(
        1,
        vec![local_source.create(1, 0), limit.create(1, 0)],
        None,
        Vec::new(),
        state,
        None,
    );
    assert_eq!(
        consumer.process(Duration::from_secs(1)),
        DriverState::Finished
    );
    assert_eq!(
        source_observable.generation(),
        source_generation,
        "no remote chunk or EOS is needed"
    );
    assert!(
        Arc::ptr_eq(&wait, &control_wait),
        "data and control share the driver's stable endpoint"
    );
    assert!(
        wait.generation() > generation,
        "consumer withdrawal invalidates the data wait too"
    );
    assert!(
        control_wait.generation() > control_generation,
        "consumer close invalidates the independently subscribed control wait"
    );
    producer.set_ready();
    assert_eq!(
        producer.process(Duration::ZERO),
        DriverState::Finished,
        "sink-only notification permits actual driver completion"
    );
    assert!(poll_driver_exit(&mut producer).is_ready());
    // Finished data work releases its old source subscription even while
    // the driver object and its stable control endpoint still exist.
    let retired_generation = wait.generation();
    source_observable.notify_observers();
    assert_eq!(wait.generation(), retired_generation);
    assert!(local_exchange.all_consumers_closed());
    let weak_control = Arc::downgrade(&control_wait);
    drop(control_wait);
    drop(wait);
    drop(producer);
    assert!(
        weak_control.upgrade().is_none(),
        "forwarding does not retain the driver control wait"
    );
    assert_eq!(
        local_exchange.closed_observable().num_observers(),
        0,
        "driver exit removes its scoped control subscription"
    );
}

#[test]
fn local_exchange_closed_partition_does_not_block_necessary_sibling() {
    let state = RuntimeState::default();
    let local_exchange = LocalExchange::with_watermark(
        2,
        1,
        LocalExchangePartitionSpec::HierarchicalInputSlotIds(vec![(
            SlotId::new(1),
            novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
        )]),
        1,
    );
    let sink_factory = LocalExchangeSinkOperatorFactory::new(-1, Arc::clone(&local_exchange));
    let source_factory =
        LocalExchangeSourceOperatorFactory::new(-1, 2, Arc::clone(&local_exchange));
    let mut sink = sink_factory.create(1, 0);
    install_actual_creator(sink.as_mut(), &state);
    let mut departed = source_factory.create(2, 0);
    let mut sibling = source_factory.create(2, 1);
    push_chunk(&mut sink, &state, chunk_of(&(0..64).collect::<Vec<_>>()));
    assert!(!local_exchange.need_input());
    let before = local_exchange.stats_snapshot();
    assert!(before.partitions[0].buffered_chunks > 0);
    let sibling_rows = before.partitions[1].pushed_rows;
    assert!(sibling_rows > 0);
    let wake = local_exchange.sink_observable();
    let generation = wake.generation();
    exit_now(departed.as_mut(), ExitReason::DemandEnded).unwrap();
    assert!(
        !matches!(
            source_step(&mut sink, &state).next,
            crate::exec::pipeline::step::NextStep::Finished
        ),
        "a necessary sibling keeps its producer live"
    );
    assert_eq!(
        wake.generation(),
        generation + 1,
        "one departure wakes the producer once"
    );
    assert_eq!(
        local_exchange.stats_snapshot().partitions[0].buffered_chunks,
        0
    );
    assert!(
        !local_exchange.need_input(),
        "the open sibling still owns its partition"
    );
    let mut rows = 0;
    while let Some(chunk) = pull(&mut sibling, &state) {
        rows += chunk.len() as u64;
    }
    assert_eq!(rows, sibling_rows);
    assert!(
        local_exchange.need_input(),
        "departed queue releases backpressure"
    );
    push_chunk(&mut sink, &state, chunk_of(&(64..128).collect::<Vec<_>>()));
    assert_eq!(
        local_exchange.stats_snapshot().partitions[0].buffered_chunks,
        0,
        "late partition output is discarded"
    );
    let expected = local_exchange.stats_snapshot().partitions[1].pushed_rows;
    finish_sink(&mut sink, &state);
    while let Some(chunk) = pull(&mut sibling, &state) {
        rows += chunk.len() as u64;
    }
    assert_eq!(rows, expected);
    assert!(
        matches!(
            source_step(&mut sibling, &state).next,
            crate::exec::pipeline::step::NextStep::Finished
        ),
        "necessary sibling receives normal EOS"
    );
    exit_now(sibling.as_mut(), ExitReason::Finished).unwrap();
    assert!(local_exchange.all_consumers_closed());
}
#[test]
fn conditional_bypass_cursor_is_per_producer_and_persists_across_batches() {
    use crate::exec::operators::local_exchange::LocalExchangePartitionSpec;
    use arrow::array::{ArrayRef, BooleanArray, Int32Array};
    use arrow::datatypes::DataType;
    use novarocks_local_program::SlotId;
    use novarocks_scalar_types::FunctionValueType;
    fn bypass(values: Vec<i32>) -> Chunk {
        let count = values.len();
        crate::exec::chunk::typed_fixture::columns(
            &["row", "target", "applies"],
            &[SlotId::new(1), SlotId::new(2), SlotId::new(3)],
            &[
                FunctionValueType::new(DataType::Int32, false),
                FunctionValueType::new(DataType::Int32, true),
                FunctionValueType::new(DataType::Boolean, true),
            ],
            vec![
                Arc::new(Int32Array::from(values)) as ArrayRef,
                Arc::new(Int32Array::from(vec![None::<i32>; count])),
                Arc::new(BooleanArray::from(vec![Some(false); count])),
            ],
            count,
        )
    }
    let rt = RuntimeState::default();
    let local_exchange = LocalExchange::with_watermark(
        3,
        2,
        LocalExchangePartitionSpec::ConditionalKey {
            applies: SlotId::new(3),
            keys: vec![(
                SlotId::new(2),
                novarocks_scalar_types::FunctionValueType::new(DataType::Int32, true),
            )],
        },
        1024 * 1024,
    );
    let factory = LocalExchangeSinkOperatorFactory::new(-1, local_exchange.clone());
    let mut first = factory.create(2, 0);
    let mut second = factory.create(2, 1);
    install_actual_creator(first.as_mut(), &rt);
    install_actual_creator(second.as_mut(), &rt);
    push_chunk(&mut first, &rt, bypass(vec![0, 1]));
    push_chunk(&mut second, &rt, bypass(vec![100]));
    push_chunk(&mut first, &rt, bypass(vec![2, 3]));
    push_chunk(&mut second, &rt, bypass(vec![101]));
    finish_sink(&mut first, &rt);
    finish_sink(&mut second, &rt);
    let source = LocalExchangeSourceOperatorFactory::new(-1, 3, local_exchange);
    let mut found = Vec::new();
    for partition in 0..3 {
        let mut consumer = source.create(3, partition);
        let mut rows = Vec::new();
        while let Some(chunk) = pull(&mut consumer, &rt) {
            rows.extend_from_slice(
                chunk.columns()[0]
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values(),
            );
        }
        rows.sort_unstable();
        found.push(rows);
    }
    assert_eq!(found, vec![vec![0, 3, 100], vec![1, 101], vec![2]]);
}

#[test]
fn only_the_destination_becomes_readable_until_the_last_producer_exits() {
    use crate::exec::pipeline::{shape::SourceDrain, step::NextStep};
    use novarocks_scalar_types::FunctionValueType;
    let rt = RuntimeState::default();
    let exchange = LocalExchange::with_watermark(
        4,
        2,
        LocalExchangePartitionSpec::HierarchicalInputSlotIds(vec![(
            SlotId::new(1),
            FunctionValueType::new(DataType::Int32, false),
        )]),
        1 << 20,
    );
    let sinks = LocalExchangeSinkOperatorFactory::new(-1, Arc::clone(&exchange));
    let mut first = sinks.create(2, 0);
    let mut last = sinks.create(2, 1);
    install_actual_creator(first.as_mut(), &rt);
    install_actual_creator(last.as_mut(), &rt);
    let factory = LocalExchangeSourceOperatorFactory::new(-1, 4, Arc::clone(&exchange));
    let mut sources = (0..4).map(|i| factory.create(4, i)).collect::<Vec<_>>();
    let waiting = sources
        .iter_mut()
        .enumerate()
        .map(|(lane, source)| {
            let NextStep::Wait(wait) = source_step(source, &rt).next else {
                panic!("empty input")
            };
            let SourceDrain::Wait { fact, .. } = exchange.observe_partition_drain(lane) else {
                panic!("empty drain")
            };
            assert!(Arc::ptr_eq(&wait.observable, &fact.observable));
            assert!(!wait.is_ready());
            wait
        })
        .collect::<Vec<_>>();
    push(&mut first, &rt, &[7, 7]);
    finish_sink(&mut first, &rt);
    assert_eq!(waiting.iter().filter(|wait| wait.is_ready()).count(), 1);
    for (source, wait) in sources.iter_mut().zip(&waiting) {
        if wait.is_ready() {
            assert_eq!(pull(source, &rt).unwrap().len(), 2);
        }
        assert!(matches!(source_step(source, &rt).next, NextStep::Wait(_)));
    }
    let before = waiting
        .iter()
        .map(|wait| wait.observable.generation())
        .collect::<Vec<_>>();
    finish_sink(&mut last, &rt);
    for ((source, wait), version) in sources.iter_mut().zip(&waiting).zip(before) {
        assert!(wait.observable.generation() > version);
        assert!(matches!(source_step(source, &rt).next, NextStep::Finished));
    }
}

#[test]
fn hot_destination_blocks_producers_without_stalling_ready_siblings() {
    use crate::exec::pipeline::step::NextStep;
    use novarocks_scalar_types::FunctionValueType;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let rt = RuntimeState::default();
    let exchange = LocalExchange::with_watermark(
        4,
        2,
        LocalExchangePartitionSpec::HierarchicalInputSlotIds(vec![(
            SlotId::new(1),
            FunctionValueType::new(DataType::Int32, false),
        )]),
        1,
    );
    let sinks = LocalExchangeSinkOperatorFactory::new(-1, exchange.clone());
    let mut first = sinks.create(2, 0);
    let mut last = sinks.create(2, 1);
    install_actual_creator(first.as_mut(), &rt);
    install_actual_creator(last.as_mut(), &rt);
    let factory = LocalExchangeSourceOperatorFactory::new(-1, 4, exchange.clone());
    let mut sources = (0..4).map(|i| factory.create(4, i)).collect::<Vec<_>>();
    let readable = (0..4)
        .map(|lane| exchange.source_observable(lane))
        .collect::<Vec<_>>();
    let calls = (0..4)
        .map(|_| Arc::new(AtomicUsize::new(0)))
        .collect::<Vec<_>>();
    let _subscriptions = readable
        .iter()
        .zip(&calls)
        .map(|(reader, count)| {
            let count = count.clone();
            reader.subscribe(Arc::new(move || {
                count.fetch_add(1, Ordering::Relaxed);
            }))
        })
        .collect::<Vec<_>>();
    let values = (0..128)
        .chain(std::iter::repeat_n(7, 512))
        .collect::<Vec<i32>>();
    push(&mut first, &rt, &values);
    assert!(!exchange.need_input());
    assert!(calls.iter().all(|count| count.load(Ordering::Relaxed) == 1));
    finish_sink(&mut first, &rt);
    let writable = exchange.sink_observable();
    let blocked = writable.generation();
    let mut count = 0;
    // Select the hot destination by its published volume, independently
    // of the particular partition number chosen by DriverV1.
    let hot = exchange
        .stats_snapshot()
        .partitions
        .iter()
        .position(|stats| stats.pushed_rows >= 512)
        .expect("one hot partition");
    for (lane, source) in sources.iter_mut().enumerate() {
        if lane == hot {
            continue;
        }
        count += pull(source, &rt).unwrap().len();
        assert!(matches!(source_step(source, &rt).next, NextStep::Wait(_)));
        assert_eq!(writable.generation(), blocked);
        assert!(!exchange.need_input());
    }
    count += pull(&mut sources[hot], &rt).unwrap().len();
    assert_eq!(count, values.len());
    assert!(exchange.need_input());
    assert!(writable.generation() > blocked);
    push(&mut last, &rt, &[7]);
    finish_sink(&mut last, &rt);
    assert_eq!(first_value(&pull(&mut sources[hot], &rt).unwrap()), 7);
    for source in &mut sources {
        assert!(matches!(source_step(source, &rt).next, NextStep::Finished));
    }
}

#[test]
fn last_producer_exit_wakes_all_destinations_and_preserves_the_original_stop() {
    use crate::runtime::task::ExecutionFailure;
    use novarocks_functions::KernelFailure;
    for (reason, failure) in [
        (ExitReason::Failed, KernelFailure::ResourceExhausted),
        (ExitReason::Canceled, KernelFailure::Cancelled),
    ] {
        let rt = RuntimeState::default();
        let exchange = LocalExchange::with_watermark(
            4,
            2,
            LocalExchangePartitionSpec::HierarchicalInputSlotIds(vec![(
                SlotId::new(1),
                novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
            )]),
            1 << 20,
        );
        let sinks = LocalExchangeSinkOperatorFactory::new(-1, exchange.clone());
        let mut first = sinks.create(2, 0);
        let mut last = sinks.create(2, 1);
        install_actual_creator(first.as_mut(), &rt);
        install_actual_creator(last.as_mut(), &rt);
        push(&mut first, &rt, &[9, 9]);
        finish_sink(&mut first, &rt);
        assert_eq!(exchange.stats_snapshot().remaining_producers, 1);
        push(&mut last, &rt, &[9, 9, 9]);
        let routes = exchange.stats_snapshot().partitions;
        assert_eq!(routes.iter().filter(|p| p.pushed_rows > 0).count(), 1);
        assert_eq!(routes.iter().map(|p| p.pushed_rows).sum::<u64>(), 5);
        let original = ExecutionFailure::from(failure);
        let mut listeners = Vec::new();
        for lane in 0..4 {
            let control = rt.error_state();
            let expected = original.clone();
            let reader = exchange.source_observable(lane);
            let registration = reader.subscribe(Arc::new(move || {
                assert!(control.error().unwrap().same_occurrence(&expected));
            }));
            listeners.push((reader.generation(), reader, registration));
        }
        // Driver failure is reported before the sink releases its producer.
        // Empty queues must observe the stop as well as the populated one.
        rt.error_state().set_error(original.clone());
        exit_now(last.as_mut(), reason).unwrap();
        assert_eq!(exchange.stats_snapshot().remaining_producers, 0);
        for (lane, (generation, reader, _subscription)) in listeners.into_iter().enumerate() {
            assert!(reader.generation() > generation);
            exchange.close_consumer(lane);
            assert!(exchange.is_done(lane));
        }
        assert!(rt.error().unwrap().same_occurrence(&original));
        assert!(
            exchange
                .stats_snapshot()
                .partitions
                .iter()
                .all(|p| p.buffered_chunks == 0)
        );
    }
}
