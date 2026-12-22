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
use crate::exec::chunk::Chunk;
use crate::exec::pipeline::operator::OperatorLifecycle;
#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use crate::runtime::task::ExecutionResult;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use super::{BlockedReason, Driver, DriverState, Observable};

use crate::exec::pipeline::driver_step::DriverStep;
use crate::exec::pipeline::input::PreparedInput;
use crate::exec::pipeline::operator::{FinishWatch, InputEncodingPolicy};
use crate::exec::pipeline::shape::{
    SinkKernel, SinkStep, Source, SourceKernel, SourceStart, Transform,
};
use crate::exec::pipeline::step::{NextStep, StepResult, WaitFact, WaitReason};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FinalizationState {
    Complete,
    OwedOutput,
    ExternalEvent,
}
use crate::runtime::runtime_state::RuntimeState;

/// A source that is finished before the driver's first turn, so the edge
/// into the sink closes immediately and the driver goes straight to
/// finishing it.
struct FinishedSource;

impl OperatorLifecycle for FinishedSource {
    fn name(&self) -> &str {
        "FinishedSource"
    }
}

impl SourceKernel for FinishedSource {
    fn start(&self) -> SourceStart {
        SourceStart::Finished
    }
    fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        panic!("finished source must not be polled")
    }
}

#[test]
fn retained_driver_outputs_follow_the_task_scope_until_final_release() {
    use crate::exec::chunk::{Chunk, typed_fixture};
    use crate::runtime::query_memory::QueryMemoryBinding;
    use arrow::array::Int32Array;
    use arrow::buffer::{Buffer, ScalarBuffer};
    use arrow::datatypes::DataType;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
    use novarocks_local_program::SlotId;
    use novarocks_memory::attribution::{ATTRIBUTION_TOKEN_BYTES, AttributingAllocator};
    use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};
    use novarocks_scalar_types::FunctionValueType;
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::ptr::NonNull;

    const ROWS: usize = 256;
    const BYTES: i64 = (ROWS * size_of::<i32>() + ATTRIBUTION_TOKEN_BYTES) as i64;

    struct Backing {
        allocator: Arc<AttributingAllocator<System>>,
        address: NonNull<u8>,
        layout: Layout,
    }
    // SAFETY: initialization precedes Buffer handoff, and the storage is
    // immutable until the Buffer's last owner releases it.
    unsafe impl Send for Backing {}
    unsafe impl Sync for Backing {}
    impl Drop for Backing {
        fn drop(&mut self) {
            // SAFETY: this retains the original successful allocation and layout.
            unsafe { self.allocator.dealloc(self.address.as_ptr(), self.layout) };
        }
    }

    struct EmittingSource {
        allocator: Arc<AttributingAllocator<System>>,
        remaining: i32,
    }
    impl OperatorLifecycle for EmittingSource {
        fn name(&self) -> &str {
            "EmittingSource"
        }
    }
    impl SourceKernel for EmittingSource {
        fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
            self.remaining -= 1;
            let layout = Layout::array::<i32>(ROWS).unwrap();
            // SAFETY: initialize each row within the exact successful allocation.
            let address = NonNull::new(unsafe { self.allocator.alloc(layout) }).unwrap();
            for row in 0..ROWS {
                unsafe {
                    address
                        .as_ptr()
                        .cast::<i32>()
                        .add(row)
                        .write(self.remaining)
                };
            }
            let owner = Arc::new(Backing {
                allocator: self.allocator.clone(),
                address,
                layout,
            });
            // SAFETY: the Buffer retains the original layout and final refund.
            let buffer = unsafe { Buffer::from_custom_allocation(address, layout.size(), owner) };
            let chunk = typed_fixture::columns(
                &["v"],
                &[SlotId::new(1)],
                &[FunctionValueType::new(DataType::Int32, false)],
                vec![Arc::new(Int32Array::new(
                    ScalarBuffer::new(buffer, 0, ROWS),
                    None,
                ))],
                ROWS,
            );
            let next = if self.remaining == 0 {
                NextStep::Finished
            } else {
                NextStep::Runnable
            };
            Ok(StepResult::new(Some(chunk), next, ROWS as u64))
        }
    }

    struct RetainingSink(Arc<Mutex<Vec<Chunk>>>);
    impl OperatorLifecycle for RetainingSink {
        fn name(&self) -> &str {
            "RetainingSink"
        }
    }
    impl InputEncodingPolicy for RetainingSink {}
    impl SinkKernel for RetainingSink {
        fn consume(
            &mut self,
            ctx: &mut DriverStep<'_>,
            input: PreparedInput,
        ) -> ExecutionResult<SinkStep> {
            let chunk = input.into_uncovered_chunk()?;
            ctx.check_publication()?;
            self.0.lock().unwrap().push(chunk);
            Ok(SinkStep::new(NextStep::NeedInput, ROWS as u64))
        }
    }

    let manager = LocalMemoryManager::for_worker(1 << 28, 1 << 27, 1 << 24).unwrap();
    let pool = manager.pool().unwrap();
    let first = manager.open_query(ExternalRef::new(1, 1), None).unwrap();
    let second = manager.open_query(ExternalRef::new(2, 2), None).unwrap();
    let first_task = first
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let second_task = second
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(2),
        )
        .unwrap();
    let allocator = Arc::new(AttributingAllocator::new(System));
    let hold = |scope: novarocks_memory::MemoryTrackingContext,
                id: i64,
                outputs: i32,
                retained: &Arc<Mutex<Vec<Chunk>>>| {
        let execution =
            QueryExecutionId::new(QueryId::new(id, id), AttemptId::new(1).unwrap()).unwrap();
        let binding = QueryMemoryBinding::for_worker_context(execution, &manager, scope).unwrap();
        let state = Arc::new(RuntimeState::default().with_query_memory(Some(binding)));
        let mut driver = Driver::new(
            1,
            vec![
                Box::new(Source::new(EmittingSource {
                    allocator: allocator.clone(),
                    remaining: outputs,
                })),
                Box::new(Transform::hydrating(RetainingSink(retained.clone()))),
            ],
            None,
            Vec::new(),
            state,
            None,
        );
        for _ in 0..=outputs {
            if matches!(
                driver.process(Duration::from_secs(1)),
                DriverState::Finished
            ) {
                return;
            }
        }
        panic!("the original driver did not publish all retained outputs");
    };
    let retained = Arc::new(Mutex::new(Vec::new()));
    hold(first_task.clone(), 1, 8, &retained);
    assert_eq!(first_task.accounted_bytes(), 8 * BYTES);
    assert_eq!(first.accounted_bytes(), 8 * BYTES);
    hold(first_task.clone(), 1, 64, &retained);
    assert_eq!(first_task.accounted_bytes(), 72 * BYTES);
    let sibling = Arc::new(Mutex::new(Vec::new()));
    hold(second_task.clone(), 2, 1, &sibling);
    assert_eq!(second.accounted_bytes(), BYTES);
    drop(first_task);
    assert_eq!(first.accounted_bytes(), 0);
    assert_eq!(pool.residual_bytes(), 72 * BYTES);
    assert_eq!(pool.accounted_bytes(), 73 * BYTES);
    for (index, chunk) in retained.lock().unwrap().iter().enumerate() {
        let expected = if index < 8 { 7 - index } else { 71 - index };
        let values = chunk.columns()[0]
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert!(
            values
                .values()
                .iter()
                .all(|&value| value == expected as i32)
        );
    }
    std::thread::spawn(move || drop(retained)).join().unwrap();
    assert_eq!(pool.residual_bytes(), 0);
    assert_eq!(pool.accounted_bytes(), BYTES);
    assert_eq!(second.accounted_bytes(), BYTES);
    drop(sibling);
    assert_eq!(second.accounted_bytes(), 0);
    assert_eq!(pool.accounted_bytes(), 0);
    assert_eq!(allocator.snapshot().live_bytes, 0);
}

struct PendingOnceSource {
    checks: Arc<AtomicUsize>,
}

impl OperatorLifecycle for PendingOnceSource {
    fn name(&self) -> &str {
        "PendingOnceSource"
    }
    fn observe_exit(&mut self) -> super::super::operator::ExitObservation {
        if self.checks.fetch_add(1, Ordering::SeqCst) == 0 {
            super::super::operator::ExitObservation::pending(FinishWatch::RecheckAfter(
                Duration::from_millis(1),
            ))
        } else {
            super::super::operator::ExitObservation::exited()
        }
    }
}

impl SourceKernel for PendingOnceSource {
    fn start(&self) -> SourceStart {
        SourceStart::Finished
    }
    fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        panic!("finished source must not be polled")
    }
}

/// A sink whose finishing wait is scripted, standing in for an exchange
/// sink holding a payload behind a gated outbound edge.
///
/// It mirrors the real sink where it matters: it refuses input while it
/// owes output, so the driver parks on `OutputFull` rather than spinning,
/// and it is not finished until its wait is `Complete`.
struct ScriptedSink {
    wait: Arc<Mutex<FinalizationState>>,
    finalization_steps: Arc<AtomicUsize>,
    finish_signals: AtomicUsize,
    observable: Arc<Observable>,
    open_during_first_finish: bool,
    open_after_first_wait_check: bool,
    wait_checks: AtomicUsize,
}

impl ScriptedSink {
    fn new(wait: Arc<Mutex<FinalizationState>>) -> Self {
        Self {
            wait,
            finalization_steps: Arc::new(AtomicUsize::new(0)),
            finish_signals: AtomicUsize::new(0),
            observable: Arc::new(Observable::new()),
            open_during_first_finish: false,
            open_after_first_wait_check: false,
            wait_checks: AtomicUsize::new(0),
        }
    }

    fn opening_during_first_finish(wait: Arc<Mutex<FinalizationState>>) -> Self {
        Self {
            wait,
            finalization_steps: Arc::new(AtomicUsize::new(0)),
            finish_signals: AtomicUsize::new(0),
            observable: Arc::new(Observable::new()),
            open_during_first_finish: true,
            open_after_first_wait_check: false,
            wait_checks: AtomicUsize::new(0),
        }
    }

    fn opening_after_first_wait_check(wait: Arc<Mutex<FinalizationState>>) -> Self {
        Self {
            wait,
            finalization_steps: Arc::new(AtomicUsize::new(0)),
            finish_signals: AtomicUsize::new(0),
            observable: Arc::new(Observable::new()),
            open_during_first_finish: false,
            open_after_first_wait_check: true,
            wait_checks: AtomicUsize::new(0),
        }
    }
}

impl OperatorLifecycle for ScriptedSink {
    fn name(&self) -> &str {
        "ScriptedSink"
    }
}
impl InputEncodingPolicy for ScriptedSink {}

impl ScriptedSink {
    fn advance_finalization(&mut self) -> SinkStep {
        let generation = self.observable.generation();
        let prior_calls = self.finalization_steps.fetch_add(1, Ordering::SeqCst);
        let mut wait = self.wait.lock().expect("scripted wait lock");
        if self.open_during_first_finish
            && prior_calls == 0
            && *wait == FinalizationState::ExternalEvent
        {
            *wait = FinalizationState::OwedOutput;
            self.observable.notify_observers();
            return SinkStep::new(NextStep::Runnable, 0);
        }
        let observed = *wait;
        if self.open_after_first_wait_check
            && self.wait_checks.fetch_add(1, Ordering::SeqCst) == 0
            && observed == FinalizationState::ExternalEvent
        {
            *wait = FinalizationState::OwedOutput;
            self.observable.notify_observers();
        }
        match observed {
            FinalizationState::Complete => SinkStep::new(NextStep::Finished, 0),
            FinalizationState::OwedOutput => {
                *wait = FinalizationState::Complete;
                SinkStep::new(NextStep::Finished, 0)
            }
            FinalizationState::ExternalEvent => SinkStep::new(
                NextStep::Wait(WaitFact {
                    reason: WaitReason::Output,
                    observable: self.observable.clone(),
                    observed_generation: generation,
                    deadline: None,
                }),
                0,
            ),
        }
    }
}
impl SinkKernel for ScriptedSink {
    fn consume(&mut self, _: &mut DriverStep<'_>, _: PreparedInput) -> ExecutionResult<SinkStep> {
        panic!("scripted finalization sink has an empty input stream")
    }
    fn poll(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<SinkStep> {
        Ok(self.advance_finalization())
    }
    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<SinkStep> {
        assert_eq!(
            self.finish_signals.fetch_add(1, Ordering::SeqCst),
            0,
            "EOS is signaled only once; later steps resume the continuation"
        );
        Ok(self.advance_finalization())
    }
}

struct ConversionSource {
    chunks: std::collections::VecDeque<Chunk>,
    exited: Arc<AtomicBool>,
}

impl OperatorLifecycle for ConversionSource {
    fn name(&self) -> &str {
        "ConversionSource"
    }

    fn observe_exit(&mut self) -> super::super::operator::ExitObservation {
        if self.exited.load(Ordering::SeqCst) {
            super::super::operator::ExitObservation::exited()
        } else {
            super::super::operator::ExitObservation::pending(FinishWatch::RecheckAfter(
                Duration::ZERO,
            ))
        }
    }
}

impl SourceKernel for ConversionSource {
    fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        let chunk = self.chunks.pop_front().expect("admitted source batch");
        let next = if self.chunks.is_empty() {
            NextStep::Finished
        } else {
            NextStep::Runnable
        };
        let rows = chunk.len() as u64;
        Ok(StepResult::new(Some(chunk), next, rows))
    }
}

type ConversionObservation = (Chunk, novarocks_value_arrays::decode::ConversionStats);

struct ConversionSink {
    finalization: ScriptedSink,
    observations: Arc<Mutex<Vec<ConversionObservation>>>,
}

impl OperatorLifecycle for ConversionSink {
    fn name(&self) -> &str {
        "ConversionSink"
    }
}

impl InputEncodingPolicy for ConversionSink {}

impl SinkKernel for ConversionSink {
    fn consume(
        &mut self,
        ctx: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<SinkStep> {
        let output = input.into_uncovered_chunk()?;
        let rows = output.len() as u64;
        self.observations
            .lock()
            .unwrap()
            .push((output, ctx.value_conversions().stats()));
        Ok(SinkStep::new(NextStep::NeedInput, rows))
    }

    fn poll(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<SinkStep> {
        self.finalization.poll(ctx)
    }

    fn finish(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<SinkStep> {
        self.finalization.finish(ctx)
    }
}

#[test]
fn driver_conversion_ends_before_backpressure_and_only_output_keeps_source_custody() {
    use crate::exec::chunk::{ChunkSchema, ChunkSlotSchema};
    use crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory;
    use arrow::array::{ArrayRef, DictionaryArray, Int32Array, StringArray, StringViewArray};
    use arrow::datatypes::{DataType, Field, Int32Type};
    use novarocks_local_program::SlotId;
    use novarocks_scalar_types::{
        FunctionValueType, ValueTypeStorageHold, ValueTypeStorageLifetime,
    };

    struct SourceHold;
    impl ValueTypeStorageHold for SourceHold {}

    for terminal in 0..3 {
        let exited = Arc::new(AtomicBool::new(false));
        let wait = Arc::new(Mutex::new(FinalizationState::ExternalEvent));
        let runtime = Arc::new(RuntimeState::default());
        let finalization = ScriptedSink::new(wait.clone());
        let sink_ready = finalization.observable.clone();
        let observations = Arc::new(Mutex::new(Vec::new()));
        let mut sink = Transform::hydrating(ConversionSink {
            finalization,
            observations: observations.clone(),
        });
        sink.set_construction_factory(
            try_runtime_input_construction_factory(
                crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
                LayoutProbe::new("driver conversion operation"),
                runtime.error_state(),
            )
            .unwrap(),
        );

        let hold = Arc::new(SourceHold);
        let weak_hold = Arc::downgrade(&hold);
        let storage = ValueTypeStorageLifetime::held(hold);
        let values: ArrayRef = Arc::new(StringArray::from(vec![
            "the actual shared external payload",
        ]));
        let weak_values = Arc::downgrade(&values);
        let dictionary: ArrayRef = Arc::new(
            DictionaryArray::<Int32Type>::try_new(Int32Array::from(vec![0, 0]), values).unwrap(),
        );
        let declaration = FunctionValueType::new(DataType::Utf8View, false);
        let slot = ChunkSlotSchema::try_new_typed(
            SlotId::new(1),
            Arc::new(Field::new("payload", dictionary.data_type().clone(), false)),
            declaration.typed_binding().clone(),
            None,
            storage.clone(),
        )
        .unwrap();
        let source = Chunk::try_new_typed_with_columns_owned_observed::<
            crate::runtime::task::ExecutionFailure,
            _,
        >(
            Arc::new(ChunkSchema::try_new_typed(vec![slot], storage.clone()).unwrap()),
            vec![dictionary],
            2,
            storage,
            |_| Ok(()),
        )
        .unwrap();
        let mut driver = Driver::new(
            1,
            vec![
                Box::new(Source::new(ConversionSource {
                    chunks: [source].into(),
                    exited: exited.clone(),
                })),
                Box::new(sink),
            ],
            None,
            Vec::new(),
            runtime,
            None,
        );

        assert_eq!(
            driver.process(Duration::from_secs(1)),
            DriverState::Blocked(BlockedReason::OutputFull)
        );
        let (output, stats) = observations.lock().unwrap().pop().expect("hydrated output");
        assert_eq!(stats.converted_values, 1);
        assert_eq!(stats.cache_hits, 0);
        assert!(
            weak_values.upgrade().is_none(),
            "conversion does not keep the original value array through backpressure"
        );
        let state = match terminal {
            0 => {
                *wait.lock().unwrap() = FinalizationState::Complete;
                sink_ready.notify_observers();
                driver.set_ready();
                driver.process(Duration::from_secs(1))
            }
            1 => driver.finish_with_state(DriverState::Canceled),
            _ => driver.finish_with_state(DriverState::Failed(
                novarocks_functions::KernelFailure::ResourceExhausted.into(),
            )),
        };
        assert_eq!(state, DriverState::PendingFinish);
        assert!(
            weak_hold.upgrade().is_some(),
            "published alias keeps actual source custody"
        );
        let view = output.columns()[0]
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(view.value(1), "the actual shared external payload");
        drop(output);
        assert!(
            weak_hold.upgrade().is_none(),
            "last published alias releases source custody"
        );
        exited.store(true, Ordering::SeqCst);
        let final_state = driver.process(Duration::from_secs(1));
        assert!(!matches!(final_state, DriverState::PendingFinish));
    }
}

#[test]
fn actual_iceberg_dictionary_values_are_converted_once_per_driver_operation() {
    use crate::exec::pipeline::driver_step::ConnectorTurnControl;
    use arrow::array::{Array, DictionaryArray, StringViewArray};
    use arrow::datatypes::{DataType, Field, Int32Type};
    use futures::StreamExt;
    use novarocks_iceberg::typed_read::reader_test_fixture::{
        FIRST_VALUE, SECOND_VALUE, open_view_scan,
    };
    use novarocks_local_program::SlotId;
    use novarocks_scalar_types::{FunctionValueType, ValueTypeStorageLifetime};

    use crate::connector::SourcePageConverter;
    use crate::exec::chunk::{ChunkSchema, ChunkSlotSchema};
    use crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory;
    use crate::runtime::task::ExecutionFailure;

    let file = std::env::temp_dir().join(format!(
        "novarocks-dictionary-{}.parquet",
        uuid::Uuid::now_v7()
    ));
    struct RemoveFile(std::path::PathBuf);
    impl Drop for RemoveFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }
    let file = RemoveFile(file);
    let io = tokio::runtime::Runtime::new().unwrap();
    let (mut host, turn) = ConnectorTurnControl::new();
    let mut stream = open_view_scan(&file.0, io.handle(), &turn, true);
    let runtime = Arc::new(RuntimeState::default());
    let factory = try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        crate::runtime::layout_probe::LayoutProbe::new("real reader conversion"),
        runtime.error_state(),
    )
    .unwrap();
    let storage = ValueTypeStorageLifetime::pure();
    let slot = ChunkSlotSchema::try_new_typed(
        SlotId::new(1),
        Arc::new(Field::new("s", DataType::Utf8View, true)),
        FunctionValueType::new(DataType::Utf8View, true)
            .typed_binding()
            .clone(),
        Some(1),
        storage.clone(),
    )
    .unwrap();
    let schema = Arc::new(ChunkSchema::try_new_typed(vec![slot], storage.clone()).unwrap());
    let mut converter = SourcePageConverter::with_output_schema(schema);

    let mut dictionaries = Vec::<Weak<dyn Array>>::new();
    let mut chunks = std::collections::VecDeque::new();
    for index in 0..4 {
        host.begin(std::time::Instant::now() + Duration::from_secs(3600));
        let page = io.block_on(stream.next()).unwrap().unwrap();
        let source = page
            .block(0)
            .unwrap()
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .expect("real Iceberg dictionary");
        let identity = Arc::downgrade(source.values());
        let chunk = converter
            .convert_with_factory(page, factory.as_ref())
            .unwrap();
        assert_eq!(chunk.len(), 4);
        let values = chunk.columns()[0]
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .expect("converted dictionary")
            .values();
        assert!(Weak::ptr_eq(&identity, &Arc::downgrade(values)));
        if let Some(previous) = dictionaries.last() {
            assert_eq!(Weak::ptr_eq(previous, &identity), index % 2 != 0);
        }
        dictionaries.push(identity);
        let slice = chunk
            .slice_typed_observed::<ExecutionFailure, _>(1, 2, storage.clone(), |_| Ok(()))
            .unwrap();
        let sliced_values = slice.columns()[0]
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .unwrap()
            .values();
        assert!(Arc::ptr_eq(sliced_values, values));
        chunks.push_back(chunk);
    }
    host.begin(std::time::Instant::now() + Duration::from_secs(3600));
    assert!(io.block_on(stream.next()).is_none());
    io.block_on(stream.close()).unwrap();
    drop(converter);

    let observations = Arc::new(Mutex::new(Vec::new()));
    let finalization = ScriptedSink::new(Arc::new(Mutex::new(FinalizationState::Complete)));
    let mut sink = Transform::hydrating(ConversionSink {
        finalization,
        observations: observations.clone(),
    });
    sink.set_construction_factory(factory);
    let mut driver = Driver::new(
        1,
        vec![
            Box::new(Source::new(ConversionSource {
                chunks,
                exited: Arc::new(AtomicBool::new(true)),
            })),
            Box::new(sink),
        ],
        None,
        Vec::new(),
        runtime,
        None,
    );
    assert_eq!(
        driver.process(Duration::from_secs(1)),
        DriverState::Finished
    );
    let observations = observations.lock().unwrap();
    assert_eq!(observations.len(), 4);
    for ((chunk, stats), expected) in
        observations
            .iter()
            .zip([FIRST_VALUE, FIRST_VALUE, SECOND_VALUE, SECOND_VALUE])
    {
        let output = chunk.columns()[0]
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(
            output.iter().collect::<Vec<_>>(),
            [Some(expected), None, Some(expected), Some(expected)]
        );
        assert_eq!(stats.converted_values, 1);
        assert_eq!(stats.cache_hits, 0);
    }
    assert!(
        dictionaries.iter().all(|values| values.upgrade().is_none()),
        "no completed conversion keeps the original Parquet value array"
    );
}

/// An asynchronous source can stop being pending between the driver's
/// first check and its terminal-state check. That transition cannot
/// complete the driver while the exchange sink still owes its EOS.
#[test]
fn clearing_pending_finish_does_not_skip_the_terminal_sink() {
    let checks = Arc::new(AtomicUsize::new(0));
    let wait = Arc::new(Mutex::new(FinalizationState::ExternalEvent));
    let sink = ScriptedSink::new(wait);
    let finishing_calls = Arc::clone(&sink.finalization_steps);
    let mut driver = Driver::new(
        1,
        vec![
            Box::new(Source::new(PendingOnceSource {
                checks: Arc::clone(&checks),
            })),
            Box::new(Transform::hydrating(sink)),
        ],
        None,
        Vec::new(),
        Arc::new(RuntimeState::default()),
        None,
    );

    assert_eq!(
        driver.process(Duration::from_millis(10)),
        DriverState::Blocked(BlockedReason::OutputFull)
    );
    assert!(checks.load(Ordering::SeqCst) >= 1);
    assert!(finishing_calls.load(Ordering::SeqCst) >= 1);

    let state = driver.process(Duration::from_millis(10));
    assert!(matches!(
        state,
        DriverState::Blocked(BlockedReason::OutputFull)
    ));
    assert!(finishing_calls.load(Ordering::SeqCst) >= 1);
}

/// The defect this catches: a finishing sink can move from waiting on an
/// external event to owing output that only another driver turn can push.
/// The event-driven driver must park on the sink's stable observable and
/// resume from its generation change; it must neither poll the sink nor
/// latch finishing before the owed output is sent.
///
/// The consequence is a query that hangs with no failure anywhere. The one
/// producer holding rows parks with the payload in hand, never sends its
/// end of stream, the receiving exchange counts senders until the
/// statement deadline, and the coordinator's read completion -- which waits
/// on the root task's FINISHED and its own end of stream, neither of which
/// fails on absence -- waits with it. Measured on a real 1FE+3BE cluster
/// as a distributed `SELECT ... ORDER BY` timing out after 120 s: two of
/// three producers, both with no rows to send, sealed their stream; the
/// third, with the two matching rows, parked and stayed parked.
#[test]
fn a_parked_driver_is_re_readied_once_its_sink_can_push_the_output_it_owes() {
    let runtime_state = Arc::new(RuntimeState::default());
    // The edge is closed: the sink is waiting for a decision only the
    // coordinator can make.
    let wait = Arc::new(Mutex::new(FinalizationState::ExternalEvent));
    let sink = ScriptedSink::new(Arc::clone(&wait));
    let calls = Arc::clone(&sink.finalization_steps);
    let sink_observable = Arc::clone(&sink.observable);
    let mut driver = Driver::new(
        1,
        vec![
            Box::new(Source::new(FinishedSource)),
            Box::new(Transform::hydrating(sink)),
        ],
        None,
        Vec::new(),
        runtime_state,
        None,
    );

    let state = driver.process(Duration::from_millis(10));
    assert!(
        matches!(state, DriverState::Blocked(BlockedReason::OutputFull)),
        "actual: {state:?}"
    );
    let turns_before_parking = calls.load(Ordering::SeqCst);
    assert!(
        turns_before_parking >= 1,
        "the driver gives finishing at least one turn before it parks"
    );
    let (blocked, generation, deadline) = driver
        .blocked_observable_snapshot()
        .expect("finishing wait must freeze the sink readiness event");
    assert_eq!(generation, blocked.generation());
    assert!(deadline.is_none());

    // The edge opens. The sink publishes that the payload it parked is now
    // output only its own next turn can push, and the scheduler requeues
    // the driver from the generation change.
    *wait.lock().expect("scripted wait lock") = FinalizationState::OwedOutput;
    sink_observable.notify_observers();
    assert_ne!(generation, blocked.generation());
    driver.set_ready();

    // And the turn it is re-readied for is the one that pushes it.
    let state = driver.process(Duration::from_millis(10));
    assert!(matches!(state, DriverState::Finished), "actual: {state:?}");
    assert!(
        calls.load(Ordering::SeqCst) > turns_before_parking,
        "the re-readied turn is the one that finishes the sink"
    );
}

#[test]
fn a_gate_open_during_finishing_cannot_park_output_owed_by_the_driver() {
    let wait = Arc::new(Mutex::new(FinalizationState::ExternalEvent));
    let sink = ScriptedSink::opening_during_first_finish(Arc::clone(&wait));
    let calls = Arc::clone(&sink.finalization_steps);
    let mut driver = Driver::new(
        2,
        vec![
            Box::new(Source::new(FinishedSource)),
            Box::new(Transform::hydrating(sink)),
        ],
        None,
        Vec::new(),
        Arc::new(RuntimeState::default()),
        None,
    );

    let state = driver.process(Duration::from_millis(10));

    assert!(matches!(state, DriverState::Finished), "actual: {state:?}");
    assert_eq!(
        *wait.lock().expect("scripted wait lock"),
        FinalizationState::Complete
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn a_gate_open_after_finishing_check_cannot_park_output_owed_by_the_driver() {
    let wait = Arc::new(Mutex::new(FinalizationState::ExternalEvent));
    let sink = ScriptedSink::opening_after_first_wait_check(Arc::clone(&wait));
    let calls = Arc::clone(&sink.finalization_steps);
    let mut driver = Driver::new(
        3,
        vec![
            Box::new(Source::new(FinishedSource)),
            Box::new(Transform::hydrating(sink)),
        ],
        None,
        Vec::new(),
        Arc::new(RuntimeState::default()),
        None,
    );

    let state = driver.process(Duration::from_millis(10));
    assert!(matches!(state, DriverState::Finished), "actual: {state:?}");
    assert_eq!(
        *wait.lock().expect("scripted wait lock"),
        FinalizationState::Complete
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

mod demand;
mod exit;
mod fanout_exit;
mod frontier;

#[test]
fn query_memory_step_tracks_only_its_task_and_keeps_the_original_owner_across_wait() {
    use crate::runtime::query_memory::{OperatorMemoryContext, test_task_memory_context};
    let task = test_task_memory_context(1024);
    let peer = task
        .open_peer(novarocks_memory::MemoryConsumer::Stage(2))
        .unwrap();
    let memory = OperatorMemoryContext::new(task.clone(), "Operator", None);
    let wait = Arc::new(Mutex::new(FinalizationState::ExternalEvent));
    let sink = ScriptedSink::new(wait.clone());
    let observable = sink.observable.clone();
    let mut driver = Driver::new(
        1,
        vec![
            Box::new(Source::new(FinishedSource)),
            Box::new(Transform::hydrating(sink)),
        ],
        None,
        Vec::new(),
        Arc::new(RuntimeState::default()),
        None,
    );
    driver.operators[1].memory = Some(memory.clone());
    let mut held = memory.context().unwrap().growth();
    task.run_with_boundaries(|active| {
        held.set_bytes(64).unwrap();
        let mut other = peer.growth();
        other.set_bytes(128).unwrap();
        assert_eq!(active.take_step_growth(), 64);
        assert_eq!(active.take_step_growth(), 0);
        held.set_bytes(32).unwrap();
        let mut scope = Some(active);
        driver
            .check_step_boundary(&mut scope, 1, Duration::ZERO)
            .unwrap();
        driver
            .check_step_boundary(&mut scope, 1, Duration::ZERO)
            .unwrap();
        assert_eq!(driver.released_ordinary_bytes, 32);
    })
    .unwrap();
    assert!(matches!(
        driver.process(Duration::from_secs(1)),
        DriverState::Blocked(BlockedReason::OutputFull)
    ));
    assert_eq!(task.accounted_bytes(), 32);
    assert_eq!(peer.accounted_bytes(), 0);
    *wait.lock().unwrap() = FinalizationState::OwedOutput;
    observable.notify_observers();
    driver.set_ready();
    assert_eq!(
        driver.process(Duration::from_secs(1)),
        DriverState::Finished
    );
    drop(driver);
    assert_eq!(memory.peak_bytes(), Some(64));
    drop((memory, held));
    assert_eq!(task.accounted_bytes(), 0);
}
