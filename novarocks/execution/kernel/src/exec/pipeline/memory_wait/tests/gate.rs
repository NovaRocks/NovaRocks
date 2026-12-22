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
    let state = RuntimeState::for_local_execution(
        None,
        None,
        Some(query_id),
        None,
        None,
        Some(runtime.clone()),
    )
    .with_query_memory(Some(memory));
    let exchange =
        LocalExchange::new_with_limits(1, 1, LocalExchangePartitionSpec::Single, 1 << 20, 100);
    exchange.accept(chunk(1)).unwrap();
    let rows = Arc::new(AtomicUsize::new(0));
    let operators: Vec<Box<dyn Operator>> = vec![
        match union {
            Some(shared) => {
                shared.bind_runtime(&state).unwrap();
                UnionAllSourceOperatorFactory::new(shared, 1).create(1, 0)
            }
            None => LocalExchangeSourceOperatorFactory::new(1, 1, exchange.clone()).create(1, 0),
        },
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
        let shared = UnionAllSharedState::new_with_limits(1, 1, 1024, 1024);
        let mut fixture = attributed_driver(QueryId::new(17, 17), None, Some(shared.clone()));
        shared.push_chunk(chunk(1)).unwrap();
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
    let shared = UnionAllSharedState::new_with_limits(1, 1, 1024, 1024);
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
