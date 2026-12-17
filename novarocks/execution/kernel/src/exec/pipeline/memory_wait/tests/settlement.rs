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

use super::{fixtures::TURN, gate::chunk};
use crate::exec::chunk::Chunk;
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
    step::{AdmissionNext, InputResult, NextStep, StepResult},
};
use crate::runtime::{
    execution_runtime::test_execution_runtime, query_memory::QueryMemoryBinding,
    runtime_state::RuntimeState, task::ExecutionResult,
};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use novarocks_memory::{AttemptMemoryLimit, ExternalRef, MemoryConsumer};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

const MIB: u64 = 1024 * 1024;

struct HandoffSink {
    queue: Arc<LocalExchanger>,
    original: arrow::array::ArrayRef,
    offers: Arc<AtomicUsize>,
}

impl OperatorLifecycle for HandoffSink {
    fn name(&self) -> &str {
        "HANDOFF_SINK"
    }
}

impl StepOperator for HandoffSink {
    fn initial_step(&self) -> NextStep {
        NextStep::NeedInput
    }

    fn try_push(&mut self, _: &mut DriverStep<'_>, input: RawInput) -> InputResult {
        use crate::exec::pipeline::step::{WaitFact, WaitReason};
        self.offers.fetch_add(1, Ordering::Relaxed);
        assert!(Arc::ptr_eq(
            &input.original_for_test().columns()[0],
            &self.original
        ));
        let observable = self.queue.sink_observable();
        let observed_generation = observable.generation();
        if !self.queue.need_input() {
            return InputResult::Deferred {
                input,
                next: AdmissionNext::Wait(WaitFact {
                    observable,
                    observed_generation,
                    reason: WaitReason::Output,
                    deadline: None,
                }),
            };
        }
        self.queue
            .accept(input.original_for_test().clone())
            .unwrap();
        InputResult::Accepted(Ok(StepResult::new(None, NextStep::NeedInput, 1)))
    }

    fn drive(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        Ok(StepResult::new(None, NextStep::Finished, 0))
    }

    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<()> {
        Ok(())
    }
}

struct OtherEdgeStage {
    primed: Option<Chunk>,
    accepted: Arc<AtomicUsize>,
}

impl OperatorLifecycle for OtherEdgeStage {
    fn name(&self) -> &str {
        "MEMORY_WAIT_TEST_STAGE"
    }
}

impl StepOperator for OtherEdgeStage {
    fn initial_step(&self) -> NextStep {
        if self.primed.is_some() {
            NextStep::Runnable
        } else {
            NextStep::NeedInput
        }
    }

    fn try_push(&mut self, _: &mut DriverStep<'_>, _: RawInput) -> InputResult {
        self.accepted.fetch_add(1, Ordering::Relaxed);
        InputResult::Accepted(Ok(StepResult::new(None, NextStep::NeedInput, 1)))
    }

    fn drive(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        Ok(StepResult::new(self.primed.take(), NextStep::NeedInput, 1))
    }

    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<()> {
        Ok(())
    }
}

#[test]
fn a_deferred_push_preserves_its_input_while_another_edge_advances() {
    let runtime = test_execution_runtime();
    let node = runtime.node_memory();
    let manager = runtime.memory_manager();
    let pool = manager.pool_handle().unwrap();
    let queue = LocalExchanger::new_handoff(1, 1, 1);
    queue.accept(chunk(0)).unwrap();
    let original = chunk(2);
    let original_array = original.columns()[0].clone();
    let query_id = QueryId::new(21, 2);
    let query = manager
        .open_query(ExternalRef::new(21, 2), Some(16 * MIB))
        .unwrap();
    let scope = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let execution = QueryExecutionId::new(query_id, AttemptId::new(1).unwrap()).unwrap();
    let binding = QueryMemoryBinding::for_worker_context(execution, manager, scope).unwrap();
    let state = RuntimeState::for_local_execution(
        None,
        None,
        Some(query_id),
        None,
        None,
        Some(runtime.clone()),
    )
    .with_query_memory(Some(binding));
    let exchange =
        LocalExchanger::new_with_limits(1, 1, LocalExchangePartitionSpec::Single, 1 << 20, 100);
    exchange.accept(chunk(1)).unwrap();
    let upstream_accepted = Arc::new(AtomicUsize::new(0));
    let offers = Arc::new(AtomicUsize::new(0));
    let operators: Vec<Box<dyn Operator>> = vec![
        LocalExchangeSourceFactory::new(1, 1, exchange).create(1, 0),
        Box::new(OtherEdgeStage {
            primed: None,
            accepted: upstream_accepted.clone(),
        }),
        Box::new(OtherEdgeStage {
            primed: Some(original),
            accepted: Arc::new(AtomicUsize::new(0)),
        }),
        Box::new(HandoffSink {
            queue: queue.clone(),
            original: original_array.clone(),
            offers: offers.clone(),
        }),
    ];
    let mut driver = PipelineDriver::new(0, operators, None, Vec::new(), Arc::new(state), None);

    assert_eq!(
        driver.process(TURN),
        DriverState::Blocked(BlockedReason::OutputFull)
    );
    assert_eq!(upstream_accepted.load(Ordering::Relaxed), 1);
    assert_eq!(offers.load(Ordering::Relaxed), 1);
    assert!(node.waits().is_empty());
    queue.pop_chunk(0).unwrap();
    assert_eq!(
        driver.process(TURN),
        DriverState::Blocked(BlockedReason::InputEmpty)
    );
    assert_eq!(offers.load(Ordering::Relaxed), 2);
    assert_eq!(upstream_accepted.load(Ordering::Relaxed), 1);
    assert!(node.waits().is_empty());
    assert!(Arc::ptr_eq(
        &queue.pop_chunk(0).unwrap().columns()[0],
        &original_array
    ));
    assert_eq!(pool.accounted_bytes(), 0);
    drop(driver);
    runtime.shutdown_driver_execution().unwrap();
}
