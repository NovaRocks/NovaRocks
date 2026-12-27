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

use super::super::{
    union_all_sink::UnionAllSinkOperatorFactory, union_all_source::UnionAllSourceOperatorFactory,
};
use super::*;
use crate::exec::{
    chunk::ChunkSchema,
    pipeline::{
        driver_step::{DriverStep, DriverTurn},
        input::RawInput,
        operator::ExitReason,
        operator_exit::test_support::{ExitProbe, exit_now},
        operator_factory::OperatorFactory,
        shape::SourceRead,
        step::{AdmissionNext, InputResult},
        test_driver::TestDriver,
    },
};
use arrow::{
    array::{ArrayRef, Int32Array},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use novarocks_local_program::SlotId;

fn with_test_step<T>(rt: &RuntimeState, action: impl FnOnce(&mut DriverStep<'_>) -> T) -> T {
    let control = rt.error_state();
    let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
    action(&mut DriverStep::new(
        &control,
        &mut work,
        &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
    ))
}
fn chunk(rows: usize) -> Chunk {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
    let shape = ChunkSchema::try_ref_from_schema_and_slot_ids(&schema, &[SlotId::new(1)]).unwrap();
    Chunk::try_new_with_chunk_schema(
        RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from((0..rows as i32).collect::<Vec<_>>())) as ArrayRef],
        )
        .unwrap(),
        shape,
    )
    .unwrap()
}
#[test]
fn waterline_defers_original_input_and_dequeue_invalidates_wait() {
    let rt = RuntimeState::default();
    let shared = UnionAllSharedState::with_watermark(1, 7, 1);
    let mut sink = UnionAllSinkOperatorFactory::new(shared.clone(), 7).create(1, 0);
    sink.bind_runtime_state(&rt).unwrap();
    let mut calls = TestDriver::new(sink.as_mut(), &rt);
    calls.input_and_collect(chunk(100)).unwrap();
    assert!(
        !shared.need_input(),
        "a single chunk may cross the waterline from below"
    );
    let original = chunk(1);
    let array = original.columns()[0].clone();
    let input = RawInput::for_test(original);
    let InputResult::Deferred {
        input,
        next: AdmissionNext::Wait(wait),
    } = calls.try_push(input)
    else {
        panic!("a full queue must retain the original input upstream");
    };
    assert!(!wait.is_ready());
    let SourceRead::Chunk(output) = shared.next_chunk() else {
        panic!("queued large chunk");
    };
    assert_eq!(output.len(), 100);
    assert!(wait.is_ready());
    assert!(shared.need_input());
    assert!(matches!(
        calls.try_push(input),
        InputResult::Accepted(Ok(_))
    ));
    calls.drive().unwrap();
    let SourceRead::Chunk(queued) = shared.next_chunk() else {
        panic!("the original input must be retried");
    };
    assert!(Arc::ptr_eq(&array, &queued.columns()[0]));
    assert!(matches!(shared.next_chunk(), SourceRead::Pending));
}
#[test]
fn consumer_cancel_drains_custody_and_wakes_blocked_producers() {
    let rt = RuntimeState::default();
    let shared = UnionAllSharedState::with_watermark(2, 7, 1);
    let tracker = LayoutProbe::new("union retained input");
    let mut retained = chunk(2);
    retained.attach_test_source(&tracker);
    let weak = Arc::downgrade(&retained.columns()[0]);
    shared.push_chunk(retained).unwrap();
    let observable = shared.observable();
    let generation = observable.generation();
    let mut active = UnionAllSourceOperatorFactory::new(shared.clone(), 7).create(1, 0);
    active.begin_exit(ExitReason::Canceled).unwrap();
    assert!(weak.upgrade().is_none());
    assert_eq!(tracker.current(), 0);
    assert!(observable.generation() > generation);
    assert!(shared.consumer_closed());
    assert!(matches!(shared.next_chunk(), SourceRead::Finished));
    let closed_generation = observable.generation();
    assert!(ExitProbe::new().poll(active.as_mut()).is_ready());
    assert_eq!(observable.generation(), closed_generation);
    let mut sink = UnionAllSinkOperatorFactory::new(shared.clone(), 7).create(1, 0);
    sink.bind_runtime_state(&rt).unwrap();
    with_test_step(&rt, |ctx| sink.poll_control(ctx)).unwrap();
    exit_now(sink.as_mut(), ExitReason::DemandEnded).unwrap();
    assert_eq!(
        shared.inner.lock().unwrap().remaining_producers,
        1,
        "producer lifecycle settles once"
    );
}
#[test]
fn drain_observes_publication_and_last_close_without_claiming_a_queued_tail() {
    use crate::exec::pipeline::{shape::SourceDrain, step::NextStep};

    for close_before_pull in [true, false] {
        let state = RuntimeState::default();
        let shared = UnionAllSharedState::with_watermark(2, 7, 1);
        let mut source = UnionAllSourceOperatorFactory::new(shared.clone(), 7).create(1, 0);
        shared.producer_finished();
        let Some(SourceDrain::Wait {
            fact: publication,
            retained_work: false,
        }) = source.source_drain().unwrap()
        else {
            panic!("the empty queue still has one live producer");
        };
        assert!(!publication.is_ready());
        shared.push_chunk(chunk(3)).unwrap();
        assert!(publication.is_ready());
        if close_before_pull {
            shared.producer_finished();
        }
        assert!(matches!(
            source.source_drain().unwrap(),
            Some(SourceDrain::Intake)
        ));
        let control = state.error_state();
        let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
        let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
        let mut ctx =
            DriverStep::new(&control, &mut work, &mut conversions).with_source_drain(true);
        assert!(source.drive(&mut ctx).unwrap().output.is_none());
        assert!(
            !shared.need_input(),
            "the original queue still owns its tail"
        );
        let tail = source.drive_for_test(&state).unwrap();
        assert_eq!(tail.output.unwrap().len(), 3);
        assert!(matches!(tail.next, NextStep::Runnable));
        if !close_before_pull {
            let Some(SourceDrain::Wait { fact, .. }) = source.source_drain().unwrap() else {
                panic!("the original producer has not closed");
            };
            assert!(!fact.is_ready());
            shared.producer_finished();
            assert!(fact.is_ready());
        }
        assert!(matches!(
            source.source_drain().unwrap(),
            Some(SourceDrain::Finished)
        ));
        assert!(shared.normal_input_exhausted());
        let ended = source.drive_for_test(&state).unwrap();
        assert!(matches!(ended.next, NextStep::Finished));
        assert!(ended.output.is_none());
        exit_now(source.as_mut(), ExitReason::Finished).unwrap();
    }
}

#[test]
fn producer_cancel_wakes_empty_source_and_last_retained_row_precedes_eos() {
    let rt = RuntimeState::default();
    let shared = UnionAllSharedState::with_watermark(2, 7, 1024);
    let mut first = UnionAllSinkOperatorFactory::new(shared.clone(), 7).create(2, 0);
    let mut second = UnionAllSinkOperatorFactory::new(shared.clone(), 7).create(2, 1);
    first.bind_runtime_state(&rt).unwrap();
    second.bind_runtime_state(&rt).unwrap();
    let observable = shared.observable();
    let before = observable.generation();
    exit_now(first.as_mut(), ExitReason::Canceled).unwrap();
    assert!(observable.generation() > before);
    assert!(matches!(shared.next_chunk(), SourceRead::Pending));
    shared.push_chunk(chunk(3)).unwrap();
    exit_now(second.as_mut(), ExitReason::Canceled).unwrap();
    let SourceRead::Chunk(output) = shared.next_chunk() else {
        panic!("tail is retained before EOS");
    };
    assert_eq!(output.len(), 3);
    assert!(matches!(shared.next_chunk(), SourceRead::Finished));
}

#[test]
fn runtime_bound_union_uses_the_worker_watermark_without_scaling_it_by_producers() {
    let runtime = crate::runtime::execution_runtime::test_execution_runtime();
    let state = RuntimeState::for_local_execution(None, None, None, None, Some(runtime.clone()));
    let bytes = runtime.config().local_exchange_buffer_bytes;
    let one = chunk(1).estimated_bytes() + size_of::<QueuedChunk>();
    let count = bytes.div_ceil(one);
    for producers in [1, 8] {
        let shared = UnionAllSharedState::new(producers, 7);
        shared.bind_runtime(&state).unwrap();
        for _ in 0..count {
            assert!(shared.need_input());
            shared.push_chunk(chunk(1)).unwrap();
        }
        assert!(!shared.need_input());
        let memory = shared.memory.get().unwrap();
        assert_eq!(memory.get_memory_usage(), count * one);
        assert!(matches!(shared.next_chunk(), SourceRead::Chunk(_)));
        assert!(shared.need_input());
        shared.close_consumer();
        assert_eq!(memory.get_memory_usage(), 0);
        assert_eq!(memory.get_peak_memory_usage(), count * one);
    }
    runtime.shutdown_driver_execution().unwrap();
}
