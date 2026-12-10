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
use crate::exec::pipeline::{
    driver::{DriverState, PipelineDriver},
    driver_step::DriverStep,
    operator::OperatorLifecycle,
    operator_factory::OperatorFactory,
    shape::{ControlStep, Source, SourceKernel},
    step::{NextStep, StepResult},
};
use crate::runtime::{
    execution_runtime::test_execution_runtime,
    query_memory::QueryMemoryBinding,
    runtime_state::RuntimeState,
    task::{ExecutionFailureCause, ExecutionResult},
};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use novarocks_memory::attribution::AttributingAllocator;
use novarocks_memory::{CapacityError, ExternalRef, NodeQueryMemoryLimit, WorkPublicationError};
use novarocks_memory_failure::WorkPublicationFailure;
use std::alloc::{GlobalAlloc, Layout, System};
use std::num::NonZeroU64;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

struct LimitSource {
    control_calls: Arc<AtomicUsize>,
    data_calls: Arc<AtomicUsize>,
}

impl OperatorLifecycle for LimitSource {
    fn name(&self) -> &str {
        "STEP_BOUNDARY_LIMIT_SOURCE"
    }
}

impl SourceKernel for LimitSource {
    fn poll_control(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<ControlStep> {
        if !ctx.take_control_visit() {
            return Ok(ControlStep::PagePending);
        }
        self.control_calls.fetch_add(1, Ordering::Relaxed);
        let allocator = AttributingAllocator::new(System);
        let layout = Layout::new::<[u8; 128 * 1024]>();
        // SAFETY: The test owns this temporary ordinary allocation and uses
        // the same allocator and layout for exactly one deallocation.
        unsafe {
            let pointer = allocator.alloc(layout);
            assert!(!pointer.is_null());
            allocator.dealloc(pointer, layout);
        }
        // Refunding the actual allocation cannot clear a Work limit refusal.
        Ok(ControlStep::Runnable)
    }

    fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.data_calls.fetch_add(1, Ordering::Relaxed);
        Ok(StepResult::new(None, NextStep::Finished, 0))
    }
}

#[test]
fn control_page_limit_failure_stops_before_the_next_data_action() {
    for (work_limit, node_limit) in [(256 * 1024, 64 * 1024), (64 * 1024, 256 * 1024)] {
        let runtime = test_execution_runtime();
        let authority = runtime.memory_authority();
        let work = authority
            .create_node_query_work(
                ExternalRef::new(31, 2),
                NonZeroU64::new(work_limit).unwrap(),
                NodeQueryMemoryLimit::new(node_limit, None),
            )
            .unwrap();
        let query_id = QueryId::new(31, 2);
        let execution = QueryExecutionId::new(query_id, AttemptId::new(1).unwrap()).unwrap();
        let binding =
            QueryMemoryBinding::try_new(execution, authority.clone(), work.clone()).unwrap();
        let state = RuntimeState::for_local_execution(
            None,
            None,
            Some(query_id),
            None,
            None,
            None,
            Some(runtime.clone()),
        )
        .with_query_memory(Some(binding));
        let control_calls = Arc::new(AtomicUsize::new(0));
        let data_calls = Arc::new(AtomicUsize::new(0));
        let mut driver = PipelineDriver::new(
            0,
            vec![
                Box::new(Source::new(LimitSource {
                    control_calls: control_calls.clone(),
                    data_calls: data_calls.clone(),
                })),
                crate::exec::operators::NoopSinkFactory::new().create(1, 0),
            ],
            None,
            Vec::new(),
            Arc::new(state),
            None,
        );
        let DriverState::Failed(failure) = driver.process(TURN) else {
            panic!("the control page's ordinary allocation must stop the original Work");
        };
        let ExecutionFailureCause::Domain(cause) = failure.cause() else {
            panic!("expected the typed Work publication failure");
        };
        let WorkPublicationFailure(WorkPublicationError::Capacity(refusal)) = cause
            .downcast_ref::<WorkPublicationFailure>()
            .expect("original Work limit")
        else {
            panic!("expected a capacity refusal");
        };
        if node_limit < work_limit {
            assert!(
                matches!(refusal, CapacityError::NodeQueryLimit(facts) if facts.limit == node_limit)
            );
        } else {
            assert!(
                matches!(refusal, CapacityError::QueryLimit(facts) if facts.limit == work_limit)
            );
        }
        assert_eq!(control_calls.load(Ordering::Relaxed), 1);
        assert_eq!(data_calls.load(Ordering::Relaxed), 0);
        assert_eq!(work.work_committed_bytes(), Some(0));
        drop(driver);
        runtime.shutdown_driver_execution().unwrap();
    }
}
