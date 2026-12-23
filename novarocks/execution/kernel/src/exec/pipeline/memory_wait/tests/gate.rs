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

use super::fixtures::TURN;
use crate::exec::chunk::{Chunk, ChunkSchema};
use crate::exec::operators::{
    LocalExchangeSourceOperatorFactory, UnionAllSharedState, UnionAllSourceOperatorFactory,
    local_exchange::{LocalExchange, LocalExchangePartitionSpec},
};
use crate::exec::pipeline::{
    driver::{Driver, DriverState},
    driver_step::DriverStep,
    input::RawInput,
    operator::{BlockedReason, Operator, OperatorLifecycle},
    operator_factory::OperatorFactory,
    shape::StepOperator,
    step::{AdmissionNext, InputResult, NextStep, StepResult, WaitFact, WaitReason},
};
use crate::runtime::{
    execution_runtime::{ExecutionRuntime, component_worker_runtime, test_execution_function_set},
    node_memory::{MemoryWaitOwner, MemoryWaitPhase, PoolNotificationPump, ReleaseDependency},
    observable::Observable,
    query_memory::QueryMemoryBinding,
    runtime_state::RuntimeState,
    task::ExecutionResult,
};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use novarocks_local_program::SlotId;
use novarocks_memory::{
    AttemptMemoryLimit, ExternalRef, MemoryConsumer, attribution::AttributingAllocator,
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

struct RetainedBlock(NonNull<u8>);

// SAFETY: The sink exclusively owns the allocation across turns and threads.
unsafe impl Send for RetainedBlock {}

impl RetainedBlock {
    const LAYOUT: Layout = Layout::new::<[u8; 1 << 20]>();

    fn allocate() -> Self {
        let allocator = AttributingAllocator::new(System);
        // SAFETY: This nonempty allocation has one owner and is returned
        // using this same layout.
        Self(NonNull::new(unsafe { allocator.alloc(Self::LAYOUT) }).unwrap())
    }
}

impl Drop for RetainedBlock {
    fn drop(&mut self) {
        // SAFETY: This is the sole allocation, with its original exact layout.
        unsafe { AttributingAllocator::new(System).dealloc(self.0.as_ptr(), Self::LAYOUT) };
    }
}

struct SinkCredit {
    intake_deadline: Option<crate::exec::pipeline::operator::DriverBlockDeadline>,
    writable: AtomicBool,
    event: Arc<Observable>,
}

struct RetainingSink {
    block: Option<RetainedBlock>,
    rows: Arc<AtomicUsize>,
    credit: Option<Arc<SinkCredit>>,
}

impl OperatorLifecycle for RetainingSink {
    fn name(&self) -> &str {
        "RETAINING_SINK"
    }
}

impl StepOperator for RetainingSink {
    fn initial_step(&self) -> NextStep {
        NextStep::NeedInput
    }

    fn reserve_upstream(
        &mut self,
        _: &mut DriverStep<'_>,
    ) -> ExecutionResult<crate::exec::pipeline::step::UpstreamPull> {
        use crate::exec::pipeline::step::UpstreamPull;
        if let Some(credit) = &self.credit
            && let Some(deadline) = credit.intake_deadline
        {
            let generation = credit.event.generation();
            if !credit.writable.load(Ordering::Acquire) {
                return Ok(UpstreamPull::Wait(WaitFact {
                    observable: credit.event.clone(),
                    observed_generation: generation,
                    reason: WaitReason::Output,
                    deadline: Some(deadline),
                }));
            }
        }
        Ok(UpstreamPull::Uncovered)
    }

    fn try_push(&mut self, _ctx: &mut DriverStep<'_>, input: RawInput) -> InputResult {
        if let Some(credit) = self.credit.as_ref() {
            if self.rows.load(Ordering::Relaxed) != 0 {
                // Reach the pool limit on the second offer, with that raw
                // input already on its original edge and still unaccepted.
                self.block.get_or_insert_with(RetainedBlock::allocate);
                let observed_generation = credit.event.generation();
                if !credit.writable.load(Ordering::Acquire) {
                    return InputResult::Deferred {
                        input,
                        next: AdmissionNext::Wait(WaitFact {
                            reason: WaitReason::Output,
                            observable: credit.event.clone(),
                            observed_generation,
                            deadline: None,
                        }),
                    };
                }
            }
        } else {
            self.block.get_or_insert_with(RetainedBlock::allocate);
        }
        let rows = input.rows();
        self.rows.fetch_add(rows, Ordering::Relaxed);
        drop(input);
        InputResult::Accepted(Ok(StepResult::new(None, NextStep::NeedInput, rows as u64)))
    }

    fn drive(&mut self, _ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        Ok(StepResult::new(None, NextStep::Finished, 0))
    }

    fn finish(&mut self, _ctx: &mut DriverStep<'_>) -> ExecutionResult<()> {
        self.block = None;
        Ok(())
    }
}

pub(super) fn chunk(value: i32) -> Chunk {
    use arrow::array::Int32Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
    let batch =
        RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![value]))]).unwrap();
    let chunk_schema =
        ChunkSchema::try_ref_from_schema_and_slot_ids(batch.schema().as_ref(), &[SlotId::new(1)])
            .unwrap();
    Chunk::new_with_chunk_schema(batch, chunk_schema)
}

struct ExchangeFixture {
    runtime: Arc<ExecutionRuntime>,
    owner: MemoryWaitOwner,
    pool: Arc<novarocks_memory::MemoryPool>,
    capacity: u64,
    _notification: PoolNotificationPump,
    exchange: Arc<LocalExchange>,
    rows: Arc<AtomicUsize>,
    driver: Driver,
}

fn attributed_exchange_driver(
    query_id: QueryId,
    credit: Option<Arc<SinkCredit>>,
) -> ExchangeFixture {
    attributed_driver(query_id, credit, None)
}

fn attributed_driver(
    query_id: QueryId,
    credit: Option<Arc<SinkCredit>>,
    union: Option<UnionAllSharedState>,
) -> ExchangeFixture {
    attributed_source_driver(query_id, credit, union, None)
}

fn attributed_source_driver(
    query_id: QueryId,
    credit: Option<Arc<SinkCredit>>,
    union: Option<UnionAllSharedState>,
    source: Option<Box<dyn Operator>>,
) -> ExchangeFixture {
    let (runtime, manager, notification) = component_worker_runtime(test_execution_function_set());
    let query = manager
        .open_query(
            ExternalRef::new(query_id.high() as u64, query_id.low() as u64),
            None,
        )
        .unwrap();
    let execution = QueryExecutionId::new(query_id, AttemptId::new(1).unwrap()).unwrap();
    let task = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let memory = QueryMemoryBinding::for_worker_context(execution, &manager, task).unwrap();
    let owner = MemoryWaitOwner::Query(query.id());
    let capacity = manager.pool().unwrap().capacity_bytes();
    let state =
        RuntimeState::for_local_execution(None, None, Some(query_id), None, Some(runtime.clone()))
            .with_query_memory(Some(memory));
    let exchange = LocalExchange::with_watermark(
        1,
        1,
        LocalExchangePartitionSpec::Single,
        if credit.is_none() { 1 } else { 1 << 20 },
    );
    exchange.accept(chunk(1)).unwrap();
    let rows = Arc::new(AtomicUsize::new(0));
    let operators: Vec<Box<dyn Operator>> = vec![
        source.unwrap_or_else(|| match union {
            Some(shared) => {
                shared.bind_runtime(&state).unwrap();
                UnionAllSourceOperatorFactory::new(shared, 1).create(1, 0)
            }
            None => LocalExchangeSourceOperatorFactory::new(1, 1, exchange.clone()).create(1, 0),
        }),
        Box::new(RetainingSink {
            block: None,
            rows: rows.clone(),
            credit,
        }),
    ];
    let pool = manager.pool_handle().unwrap();
    pool.publish_capacity_bytes(1 << 20);
    let driver = Driver::new(0, operators, None, Vec::new(), Arc::new(state), None);
    ExchangeFixture {
        runtime,
        owner,
        pool,
        capacity,
        _notification: notification,
        exchange,
        rows,
        driver,
    }
}

#[test]
fn local_exchange_observes_empty_eof_without_dequeuing_while_gated() {
    let mut closed = attributed_exchange_driver(QueryId::new(17, 22), None);
    assert!(!closed.exchange.need_input());
    assert!(closed.exchange.finish_producer());
    assert_eq!(closed.driver.process(TURN), DriverState::Finished);
    assert_eq!(
        closed.exchange.stats_snapshot().partitions[0].popped_chunks,
        1
    );
    assert_eq!(closed.rows.load(Ordering::Relaxed), 1);
    assert!(closed.runtime.node_memory().waits().is_empty());
    closed.runtime.shutdown_driver_execution().unwrap();
    for close in [false, true] {
        let query_id = QueryId::new(17, if close { 15 } else { 14 });
        let ExchangeFixture {
            runtime,
            owner,
            pool,
            capacity,
            _notification,
            exchange,
            rows,
            mut driver,
        } = attributed_exchange_driver(query_id, None);
        let node = runtime.node_memory();
        assert!(!exchange.need_input());
        assert_eq!(
            driver.process(TURN),
            DriverState::Blocked(BlockedReason::Memory)
        );
        let before = exchange.stats_snapshot().partitions[0].popped_chunks;
        assert_eq!(before, 1);
        assert_eq!(rows.load(Ordering::Relaxed), 1);
        let (frontier, generation, _) = driver.blocked_observable_snapshot().unwrap();
        assert!(node.waits().iter().any(|wait| wait.owner == owner
            && matches!(wait.phase, MemoryWaitPhase::Intake { net_growth_bytes, .. } if net_growth_bytes > 0)));
        if close {
            assert!(exchange.finish_producer());
            assert_ne!(frontier.generation(), generation);
            assert_eq!(driver.process(TURN), DriverState::Finished);
            assert!(node.waits().is_empty());
        } else {
            exchange.accept(chunk(2)).unwrap();
            assert_ne!(frontier.generation(), generation);
            assert_eq!(
                driver.process(TURN),
                DriverState::Blocked(BlockedReason::Memory)
            );
            let (frontier, generation, _) = driver.blocked_observable_snapshot().unwrap();
            assert_eq!(frontier.generation(), generation);
            assert_eq!(exchange.partition_buffered_chunks(0), Some((1, 1)));
            assert_eq!(
                exchange.stats_snapshot().partitions[0].popped_chunks,
                before
            );
            assert_eq!(rows.load(Ordering::Relaxed), 1);
            pool.publish_capacity_bytes(capacity);
            _notification.dispatch();
            assert_ne!(frontier.generation(), generation);
            assert!(exchange.finish_producer());
            assert_eq!(driver.process(TURN), DriverState::Finished);
            assert_eq!(rows.load(Ordering::Relaxed), 2);
        }
        assert!(node.waits().is_empty());
        runtime.shutdown_driver_execution().unwrap();
    }
}

#[test]
fn sink_credit_alone_drains_the_original_edge_while_source_intake_is_closed() {
    let credit = Arc::new(SinkCredit {
        intake_deadline: None,
        writable: AtomicBool::new(false),
        event: Arc::new(Observable::new()),
    });
    let ExchangeFixture {
        runtime,
        owner,
        pool,
        capacity,
        _notification,
        exchange,
        rows,
        mut driver,
    } = attributed_exchange_driver(QueryId::new(17, 16), Some(credit.clone()));
    exchange.accept(chunk(2)).unwrap();
    exchange.accept(chunk(3)).unwrap();
    assert_eq!(
        driver.process(TURN),
        DriverState::Blocked(BlockedReason::Memory)
    );
    let node = runtime.node_memory();
    assert!(node.release_activities().iter().any(|activity| {
        activity.owner == owner
            && activity.dependency.contains(&ReleaseDependency::InputEdge {
                receiver: 1,
                rows: 1,
            })
    }));

    let (frontier, original, _) = driver.blocked_observable_snapshot().unwrap();
    let balance = node.watch_pool_decrease().unwrap();
    credit.writable.store(true, Ordering::Release);
    credit.event.notify_observers();
    assert_ne!(frontier.generation(), original);
    assert!(!balance.notification().is_ready());
    assert_eq!(
        driver.process(TURN),
        DriverState::Blocked(BlockedReason::Memory)
    );
    assert_eq!(rows.load(Ordering::Relaxed), 2);
    assert_eq!(exchange.partition_buffered_chunks(0), Some((1, 1)));
    assert_eq!(exchange.stats_snapshot().partitions[0].popped_chunks, 2);

    pool.publish_capacity_bytes(capacity);
    _notification.dispatch();
    assert!(balance.notification().is_ready());
    assert!(exchange.finish_producer());
    assert_eq!(driver.process(TURN), DriverState::Finished);
    assert_eq!(rows.load(Ordering::Relaxed), 3);
    assert!(node.waits().is_empty());
    runtime.shutdown_driver_execution().unwrap();
}

#[test]
fn union_tail_and_eof_drain_once_without_a_pool_refund() {
    for close_before_pull in [false, true] {
        let shared = UnionAllSharedState::with_watermark(1, 1, 1);
        let mut fixture = attributed_driver(QueryId::new(17, 17), None, Some(shared.clone()));
        shared.push_chunk(chunk(1)).unwrap();
        assert!(!shared.need_input());
        if close_before_pull {
            shared.producer_finished();
        } else {
            assert_eq!(
                fixture.driver.process(TURN),
                DriverState::Blocked(BlockedReason::Memory)
            );
            assert_eq!(fixture.rows.load(Ordering::Relaxed), 1);
            assert!(fixture.pool.is_full());
            let (frontier, generation, _) = fixture.driver.blocked_observable_snapshot().unwrap();
            shared.producer_finished();
            assert_ne!(frontier.generation(), generation);
            assert!(fixture.pool.is_full());
        }
        assert_eq!(fixture.driver.process(TURN), DriverState::Finished);
        assert_eq!(fixture.rows.load(Ordering::Relaxed), 1);
        assert!(fixture.runtime.node_memory().waits().is_empty());
        fixture.runtime.shutdown_driver_execution().unwrap();
    }
}

#[test]
fn union_does_not_take_the_next_batch_under_pressure() {
    let shared = UnionAllSharedState::with_watermark(1, 1, 1024);
    let mut fixture = attributed_driver(QueryId::new(17, 18), None, Some(shared.clone()));
    shared.push_chunk(chunk(1)).unwrap();
    shared.push_chunk(chunk(2)).unwrap();
    shared.producer_finished();
    assert_eq!(
        fixture.driver.process(TURN),
        DriverState::Blocked(BlockedReason::Memory)
    );
    assert_eq!(fixture.rows.load(Ordering::Relaxed), 1);
    assert!(!shared.normal_input_exhausted());
    fixture.pool.publish_capacity_bytes(fixture.capacity);
    fixture._notification.dispatch();
    assert_eq!(fixture.driver.process(TURN), DriverState::Finished);
    assert_eq!(fixture.rows.load(Ordering::Relaxed), 2);
    fixture.runtime.shutdown_driver_execution().unwrap();
}

/// Inspect both sides of the driver's private frontier. Only the receiver
/// refuses intake. No driver allocation, pool change or new page can wake it.
#[test]
fn adjacent_output_wait_keeps_both_eof_and_recovery_without_an_extra_pull() {
    use crate::exec::pipeline::operator::DriverBlockDeadline;
    use std::time::{Duration, Instant};
    for (queued, release_output) in [(false, false), (false, true), (true, true)] {
        let deadline = DriverBlockDeadline::new(Instant::now() + Duration::from_secs(60), 1);
        let credit = Arc::new(SinkCredit {
            event: Arc::new(Observable::new()),
            writable: AtomicBool::new(false),
            intake_deadline: Some(deadline),
        });
        let ExchangeFixture {
            runtime,
            exchange,
            rows,
            mut driver,
            ..
        } = attributed_exchange_driver(QueryId::new(17, 21), Some(credit.clone()));
        if !queued {
            assert!(exchange.pop_chunk(0).is_some());
        }
        let before = exchange.stats_snapshot().partitions[0].popped_chunks;
        assert_eq!(
            driver.process(TURN),
            DriverState::Blocked(BlockedReason::OutputFull)
        );
        assert_eq!(
            exchange.stats_snapshot().partitions[0].popped_chunks,
            before
        );
        let (endpoint, generation, retry) = driver.blocked_observable_snapshot().unwrap();
        assert_eq!(retry, Some(deadline));
        if release_output {
            credit.writable.store(true, Ordering::Release);
            credit.event.notify_observers();
            assert_ne!(endpoint.generation(), generation);
            assert_eq!(
                driver.process(TURN),
                DriverState::Blocked(BlockedReason::InputEmpty)
            );
            assert_eq!(rows.load(Ordering::Relaxed), usize::from(queued));
        }
        let (endpoint, generation, _) = driver.blocked_observable_snapshot().unwrap();
        assert!(exchange.finish_producer());
        assert_ne!(endpoint.generation(), generation);
        assert_eq!(driver.process(TURN), DriverState::Finished);
        assert_eq!(rows.load(Ordering::Relaxed), usize::from(queued));
        assert_eq!(
            exchange.stats_snapshot().partitions[0].popped_chunks,
            before + u64::from(queued)
        );
        runtime.shutdown_driver_execution().unwrap();
    }
}

// Exercise both private production source/sink pairs with no allocation gate.
// Only actual dequeue or producer completion may release the driver's wait.
#[derive(Clone)]
enum LocalBuffer {
    Exchange(Arc<LocalExchange>),
    Union(UnionAllSharedState),
}

impl LocalBuffer {
    fn new(union: bool, producers: usize, watermark: usize) -> Self {
        if union {
            Self::Union(UnionAllSharedState::with_watermark(producers, 1, watermark))
        } else {
            Self::Exchange(LocalExchange::new_handoff(producers, 1, watermark))
        }
    }

    fn push(&self, value: i32) {
        match self {
            Self::Exchange(queue) => queue.accept(chunk(value)).unwrap(),
            Self::Union(queue) => queue.push_chunk(chunk(value)).unwrap(),
        }
    }

    fn finish(&self) {
        match self {
            Self::Exchange(queue) => {
                queue.finish_producer();
            }
            Self::Union(queue) => queue.producer_finished(),
        }
    }

    fn take(&self) -> Option<i32> {
        let read = match self {
            Self::Exchange(queue) => queue.next_chunk(0),
            Self::Union(queue) => queue.next_chunk(),
        };
        if let crate::exec::pipeline::shape::SourceRead::Chunk(batch) = read {
            assert_eq!(batch.len(), 1);
            Some(
                batch.columns()[0]
                    .as_any()
                    .downcast_ref::<arrow::array::Int32Array>()
                    .unwrap()
                    .value(0),
            )
        } else {
            None
        }
    }

    fn writable(&self) -> bool {
        match self {
            Self::Exchange(queue) => queue.need_input(),
            Self::Union(queue) => queue.need_input(),
        }
    }

    fn source(&self) -> Box<dyn Operator> {
        match self {
            Self::Exchange(queue) => {
                LocalExchangeSourceOperatorFactory::new(1, 1, queue.clone()).create(1, 0)
            }
            Self::Union(queue) => UnionAllSourceOperatorFactory::new(queue.clone(), 1).create(1, 0),
        }
    }

    fn sink(&self, state: &RuntimeState) -> Box<dyn Operator> {
        use crate::exec::operators::{
            LocalExchangeSinkOperatorFactory, UnionAllSinkOperatorFactory,
            aggregate_fixture::runtime_construction_factory,
        };
        let mut sink = match self {
            Self::Exchange(queue) => {
                LocalExchangeSinkOperatorFactory::new(2, queue.clone()).create(1, 0)
            }
            Self::Union(queue) => UnionAllSinkOperatorFactory::new(queue.clone(), 2).create(1, 0),
        };
        sink.set_construction_factory(runtime_construction_factory(
            crate::runtime::layout_probe::LayoutProbe::new("adjacent queue output"),
            state.error_state(),
        ));
        sink.bind_runtime_state(state).unwrap();
        sink
    }
}

#[test]
fn local_exchange_and_union_eof_do_not_require_output_recovery() {
    for union_source in [false, true] {
        for close_before_park in [false, true] {
            let input = LocalBuffer::new(union_source, 1, 1);
            let output = LocalBuffer::new(!union_source, 1, 1);
            let state = Arc::new(RuntimeState::default());
            let mut driver = Driver::new(
                0,
                vec![input.source(), output.sink(&state)],
                None,
                vec![],
                state,
                None,
            );
            input.push(41);
            if close_before_park {
                input.finish();
            } else {
                assert_eq!(
                    driver.process(TURN),
                    DriverState::Blocked(BlockedReason::OutputFull)
                );
                assert!(!output.writable());
                let (endpoint, generation, _) = driver.blocked_observable_snapshot().unwrap();
                input.finish();
                assert_ne!(endpoint.generation(), generation);
            }
            assert_eq!(driver.process(TURN), DriverState::Finished);
            assert_eq!(output.take(), Some(41));
            assert_eq!(output.take(), None);
        }
    }
}

#[test]
fn local_exchange_and_union_recheck_a_shared_output_before_pulling_again() {
    for union_source in [false, true] {
        let input = LocalBuffer::new(union_source, 1, 1);
        let output = LocalBuffer::new(!union_source, 2, 1);
        let state = Arc::new(RuntimeState::default());
        let mut driver = Driver::new(
            0,
            vec![input.source(), output.sink(&state)],
            None,
            vec![],
            state,
            None,
        );
        input.push(11);
        assert_eq!(
            driver.process(TURN),
            DriverState::Blocked(BlockedReason::OutputFull)
        );
        assert_eq!(output.take(), Some(11));
        assert_eq!(
            driver.process(TURN),
            DriverState::Blocked(BlockedReason::InputEmpty)
        );
        // The other producer fills the queue after the first producer's NeedInput.
        output.push(22);
        input.push(33);
        input.finish();
        assert_eq!(
            driver.process(TURN),
            DriverState::Blocked(BlockedReason::OutputFull)
        );
        assert!(!input.writable(), "the original input is still queued");
        let (endpoint, generation, _) = driver.blocked_observable_snapshot().unwrap();
        assert_eq!(output.take(), Some(22));
        assert_ne!(endpoint.generation(), generation);
        assert_eq!(driver.process(TURN), DriverState::Finished);
        output.finish();
        assert_eq!(output.take(), Some(33));
        assert_eq!(output.take(), None);
    }
}

#[test]
fn local_exchange_competing_reader_delivers_the_only_tail_while_output_stays_full() {
    for close_first in [false, true] {
        let input = LocalExchange::new_handoff(1, 2, 1);
        let source = LocalExchangeSourceOperatorFactory::new(1, 1, input.clone());
        let output = LocalBuffer::new(true, 2, 1);
        let state = Arc::new(RuntimeState::default());
        let mut stalled = Driver::new(
            0,
            vec![source.create(2, 0), output.sink(&state)],
            None,
            vec![],
            state.clone(),
            None,
        );
        output.push(7);
        input.accept(chunk(91)).unwrap();
        if close_first {
            assert!(input.finish_producer());
        }
        assert_eq!(
            stalled.process(TURN),
            DriverState::Blocked(BlockedReason::OutputFull)
        );
        let (endpoint, generation, _) = stalled.blocked_observable_snapshot().unwrap();
        let mut sibling = source.create(2, 1);
        let tail = sibling.drive_for_test(&state).unwrap().output.unwrap();
        assert_eq!(
            tail.columns()[0]
                .as_any()
                .downcast_ref::<arrow::array::Int32Array>()
                .unwrap()
                .value(0),
            91
        );
        if !close_first {
            assert!(input.finish_producer());
        }
        assert_ne!(endpoint.generation(), generation);
        assert_eq!(stalled.process(TURN), DriverState::Finished);
        assert!(matches!(
            sibling.drive_for_test(&state).unwrap().next,
            NextStep::Finished
        ));
        assert_eq!(input.stats_snapshot().partitions[0].popped_chunks, 1);
        output.finish();
        assert_eq!(output.take(), Some(7));
        assert_eq!(output.take(), None);
    }
}

// Simulate a different producer filling the same buffer in the interval
// between a successful pull reservation and admission of the resulting batch.
struct RacingPublication {
    output: LocalBuffer,
    growth: novarocks_memory::MemoryGrowth,
    calls: Arc<AtomicUsize>,
}

impl OperatorLifecycle for RacingPublication {
    fn name(&self) -> &str {
        "RACING_PUBLICATION"
    }
}

impl crate::exec::pipeline::shape::SourceKernel for RacingPublication {
    fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        let batch = match self.calls.fetch_add(1, Ordering::Relaxed) {
            0 => {
                self.output.push(1);
                self.growth.set_bytes(super::parking::MIB).unwrap();
                Some(chunk(2))
            }
            1 => None,
            _ => panic!("extra source poll after end"),
        };
        let next = if batch.is_some() {
            NextStep::Runnable
        } else {
            NextStep::Finished
        };
        Ok(StepResult::new(batch, next, 0))
    }
}

#[test]
fn local_exchange_and_union_recover_the_original_edge_while_intake_remains_restricted() {
    use super::parking::{MIB, PressureTask};
    use crate::exec::pipeline::shape::Source;
    for union in [false, true] {
        let task = PressureTask::new(8 * MIB);
        let pool = task.task.query().pool();
        pool.publish_capacity_bytes(MIB);
        let output = LocalBuffer::new(union, 2, 1);
        let calls = Arc::new(AtomicUsize::new(0));
        let source = RacingPublication {
            output: output.clone(),
            growth: task.task.growth(),
            calls: calls.clone(),
        };
        let mut driver = Driver::new(
            0,
            vec![Box::new(Source::new(source)), output.sink(&task.state)],
            None,
            vec![],
            task.state.clone(),
            None,
        );
        assert_eq!(
            driver.process(TURN),
            DriverState::Blocked(BlockedReason::Memory)
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert_eq!(output.take(), Some(1));
        assert_eq!(output.take(), None);
        assert_eq!(
            driver.process(TURN),
            DriverState::Blocked(BlockedReason::Memory)
        );
        assert!(pool.is_full());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert_eq!(output.take(), Some(2));
        assert_eq!(output.take(), None);
        pool.publish_capacity_bytes(2 * MIB);
        task.pump.dispatch();
        assert_eq!(driver.process(TURN), DriverState::Finished);
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        output.finish();
        assert_eq!(output.take(), None);
        drop(driver);
        task.runtime.shutdown_driver_execution().unwrap();
    }
}

#[test]
fn intersect_tail_settles_only_after_sink_credit_returns_without_a_pool_refund() {
    let target = crate::exec::pipeline::driver_step::WorkPages::ENGINE.rows();
    let (source, drained) = crate::exec::operators::setop::staged::two_intersect_ranges(target);
    let credit = Arc::new(SinkCredit {
        intake_deadline: None,
        writable: AtomicBool::new(false),
        event: Arc::new(Observable::new()),
    });
    let mut fixture = attributed_source_driver(
        QueryId::new(17, 91),
        Some(credit.clone()),
        None,
        Some(source),
    );
    assert_eq!(
        fixture.driver.process(TURN),
        DriverState::Blocked(BlockedReason::Memory)
    );
    assert_eq!(fixture.rows.load(Ordering::Relaxed), target);
    assert!(!drained());
    let balance = fixture.runtime.node_memory().watch_pool_decrease().unwrap();
    credit.writable.store(true, Ordering::Release);
    credit.event.notify_observers();
    assert!(!balance.notification().is_ready());
    assert_eq!(fixture.driver.process(TURN), DriverState::Finished);
    assert_eq!(fixture.rows.load(Ordering::Relaxed), target + 1);
    assert!(drained());
    assert!(fixture.runtime.node_memory().waits().is_empty());
    fixture.pool.publish_capacity_bytes(fixture.capacity);
    fixture.runtime.shutdown_driver_execution().unwrap();
}
