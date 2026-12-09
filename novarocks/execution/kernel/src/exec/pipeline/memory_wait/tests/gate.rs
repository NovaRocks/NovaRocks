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
    LocalExchangeSourceFactory,
    local_exchanger::{LocalExchangePartitionSpec, LocalExchanger},
};
use crate::exec::pipeline::{
    driver::{DriverState, PipelineDriver},
    driver_step::DriverStep,
    input::RawInput,
    operator::{BlockedReason, Operator, OperatorLifecycle},
    operator_factory::OperatorFactory,
    shape::StepOperator,
    step::{AdmissionNext, InputResult, NextStep, StepResult, WaitFact, WaitReason},
};
use crate::runtime::{
    execution_runtime::{ExecutionRuntime, test_execution_runtime},
    node_memory::{MemoryPressure, MemoryWaitPhase, ReleaseDependency},
    observable::Observable,
    query_memory::QueryMemoryBinding,
    runtime_state::RuntimeState,
    task::ExecutionResult,
};
use novarocks_memory::attribution::AttributingAllocator;
use novarocks_types::{AttemptId, QueryExecutionId, QueryId, SlotId};
use std::alloc::{GlobalAlloc, Layout, System};
use std::num::NonZeroU64;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

struct RetainedBlock(NonNull<u8>);

// SAFETY: The sink exclusively owns the allocation across turns and threads.
unsafe impl Send for RetainedBlock {}

impl RetainedBlock {
    const LAYOUT: Layout = Layout::new::<[u8; 1024]>();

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

    fn try_push(&mut self, _ctx: &mut DriverStep<'_>, input: RawInput) -> InputResult {
        if let Some(credit) = self.credit.as_ref() {
            if self.rows.load(Ordering::Relaxed) != 0 {
                // Open the drain gate on the second offer, with that raw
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
    work: novarocks_memory::Account,
    exchange: Arc<LocalExchanger>,
    rows: Arc<AtomicUsize>,
    driver: PipelineDriver,
}

fn attributed_exchange_driver(
    query_id: QueryId,
    credit: Option<Arc<SinkCredit>>,
) -> ExchangeFixture {
    let runtime = test_execution_runtime();
    let authority = runtime.memory_authority();
    let work = authority
        .create_governed_work(
            novarocks_memory::ExternalRef::NONE,
            NonZeroU64::new(8 << 20).unwrap(),
        )
        .unwrap();
    let execution = QueryExecutionId::new(query_id, AttemptId::new(1).unwrap()).unwrap();
    let memory = QueryMemoryBinding::try_new(execution, authority.clone(), work.clone()).unwrap();
    let state = RuntimeState::for_local_execution(
        None,
        None,
        Some(query_id),
        None,
        None,
        None,
        Some(runtime.clone()),
    )
    .with_query_memory(Some(memory));
    let exchange =
        LocalExchanger::new_with_limits(1, 1, LocalExchangePartitionSpec::Single, 1 << 20, 100);
    exchange.accept(None, chunk(1)).unwrap();
    let rows = Arc::new(AtomicUsize::new(0));
    let operators: Vec<Box<dyn Operator>> = vec![
        LocalExchangeSourceFactory::new(1, 1, exchange.clone()).create(1, 0),
        Box::new(RetainingSink {
            block: None,
            rows: rows.clone(),
            credit,
        }),
    ];
    let driver = PipelineDriver::new(0, operators, None, Vec::new(), Arc::new(state), None);
    let node = runtime.node_memory();
    node.observe_pressure(MemoryPressure {
        revision: 1,
        target_bytes: authority.capacity_bytes(),
        over_target: true,
    });
    node.set_enforcement(true);
    ExchangeFixture {
        runtime,
        work,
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
            work,
            exchange,
            rows,
            mut driver,
        } = attributed_exchange_driver(query_id, None);
        let authority = runtime.memory_authority();
        let node = runtime.node_memory();
        assert_eq!(
            driver.process(TURN),
            DriverState::Blocked(BlockedReason::Memory)
        );
        let before = exchange.stats_snapshot().partitions[0].popped_chunks;
        assert_eq!(before, 1);
        assert_eq!(rows.load(Ordering::Relaxed), 1);
        let (frontier, generation, _) = driver.blocked_observable_snapshot().unwrap();
        assert!(node.waits().iter().any(|wait| wait.owner == crate::runtime::node_memory::MemoryWaitOwner::Account(work.id())
            && matches!(wait.phase, MemoryWaitPhase::Gate { net_growth_bytes, .. } if net_growth_bytes > 0)));
        if close {
            assert!(exchange.finish_producer());
            assert_ne!(frontier.generation(), generation);
            assert_eq!(driver.process(TURN), DriverState::Finished);
            assert!(node.waits().is_empty());
        } else {
            exchange.accept(None, chunk(2)).unwrap();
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
            node.observe_pressure(MemoryPressure {
                revision: 2,
                target_bytes: authority.capacity_bytes(),
                over_target: false,
            });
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
        writable: AtomicBool::new(false),
        event: Arc::new(Observable::new()),
    });
    let ExchangeFixture {
        runtime,
        work,
        exchange,
        rows,
        mut driver,
    } = attributed_exchange_driver(QueryId::new(17, 16), Some(credit.clone()));
    exchange.accept(None, chunk(2)).unwrap();
    exchange.accept(None, chunk(3)).unwrap();
    assert_eq!(
        driver.process(TURN),
        DriverState::Blocked(BlockedReason::Memory)
    );
    let node = runtime.node_memory();
    assert!(node.release_activities(None).iter().any(|activity| {
        activity.work == work.id()
            && activity.dependency.contains(&ReleaseDependency::InputEdge {
                receiver: 1,
                rows: 1,
            })
    }));

    let (frontier, original, _) = driver.blocked_observable_snapshot().unwrap();
    let balance = node.watch_availability();
    credit.writable.store(true, Ordering::Release);
    credit.event.notify_observers();
    assert_ne!(frontier.generation(), original);
    assert!(!balance.is_ready());
    assert_eq!(
        driver.process(TURN),
        DriverState::Blocked(BlockedReason::Memory)
    );
    assert_eq!(rows.load(Ordering::Relaxed), 2);
    assert_eq!(exchange.partition_buffered_chunks(0), Some((1, 1)));
    assert_eq!(exchange.stats_snapshot().partitions[0].popped_chunks, 2);

    node.observe_pressure(MemoryPressure {
        revision: 2,
        target_bytes: runtime.memory_authority().capacity_bytes(),
        over_target: false,
    });
    assert!(exchange.finish_producer());
    assert_eq!(driver.process(TURN), DriverState::Finished);
    assert_eq!(rows.load(Ordering::Relaxed), 3);
    assert!(node.waits().is_empty());
    runtime.shutdown_driver_execution().unwrap();
}
