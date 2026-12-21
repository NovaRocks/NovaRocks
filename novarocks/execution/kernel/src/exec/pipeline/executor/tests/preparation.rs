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

use super::super::{prepare_pipeline_execution_from_graph, reserve_task_array};
use super::*;
use crate::exec::pipeline::builder::{PipelineGraph, PipelinePlan};
use crate::exec::pipeline::driver_step::WorkPages;
use crate::exec::pipeline::schedule::event_scheduler::DriverKey;
use crate::runtime::query_memory::limited_test_binding;
use crate::runtime::task::io::NoopTaskEventSink;
use novarocks_failure_types::FailureProjection;

struct UnreachableSource;

impl OperatorFactory for UnreachableSource {
    fn name(&self) -> &str {
        "UNREACHABLE"
    }
    fn is_source(&self) -> bool {
        true
    }
    fn create(&self, _: i32, _: i32) -> Box<dyn Operator> {
        panic!("wake reservation must precede the first driver")
    }
}

fn prepare(
    pipelines: Vec<PipelinePlan>,
    state: Arc<RuntimeState>,
) -> ExecutionResult<PreparedPipelineExecution> {
    let root = &pipelines[0];
    let dop = root.dop;
    prepare_pipeline_execution_from_graph(
        PipelineGraph {
            root_id: root.id,
            pipelines,
            work_pages: WorkPages::ENGINE,
        },
        Box::new(crate::exec::operators::NoopSinkOperatorFactory::new()),
        None,
        None,
        dop,
        state,
        None,
        None,
        None,
        Arc::new(NoopTaskEventSink),
        true,
        None,
    )
}

#[test]
fn wake_growth_refusal_precedes_all_driver_creation() {
    let binding = limited_test_binding();
    let context = binding.memory_context();
    let state = RuntimeState::for_local_execution(
        None,
        None,
        None,
        None,
        None,
        Some(test_execution_runtime()),
    )
    .with_query_memory(Some(binding.clone()));
    let mut held = context.growth();
    let width = 8;
    let bytes = size_of::<DriverKey>() as u64 * width;
    let allocated = context.query().limit_bytes() - bytes + 1;
    held.set_bytes(allocated).unwrap();
    let error = prepare(
        vec![PipelinePlan {
            id: 0,
            factories: vec![Box::new(UnreachableSource)],
            dop: width as i32,
            needs_sink: true,
        }],
        Arc::new(state),
    )
    .err()
    .expect("wake growth refused");
    let fact = error.failure_fact();
    let resource = fact.resource().unwrap();
    assert_eq!(resource.requested, Some(bytes));
    assert_eq!(resource.required_growth, Some(bytes));
    assert_eq!(resource.committed, Some(allocated));
    assert_eq!(context.query().outstanding_growth_bytes(), allocated);
    drop(held);
    assert_eq!(context.query().accounted_bytes(), 0);
}

#[test]
fn failed_task_array_allocation_keeps_the_container_error_and_returns_growth() {
    use crate::runtime::task::ExecutionFailureCause;
    use novarocks_functions::allocation_failure::AllocationRefusal;
    use std::collections::TryReserveError;

    let binding = limited_test_binding();
    let query = binding.memory_context().query();
    let original = Vec::<u8>::new().try_reserve_exact(usize::MAX).unwrap_err();
    let failure = reserve_task_array::<DriverKey>(
        Some(&binding),
        64,
        0,
        0,
        "reserve test array",
        |additional| {
            assert_eq!(additional, 64);
            assert_eq!(
                query.outstanding_growth_bytes(),
                (64 * size_of::<DriverKey>()) as u64
            );
            Err(original.clone())
        },
    )
    .unwrap_err();
    let ExecutionFailureCause::Domain(source) = failure.cause() else {
        panic!("expected allocation failure")
    };
    let cause = source
        .downcast_ref::<AllocationRefusal<TryReserveError>>()
        .unwrap();
    assert_eq!(cause.original(), &original);
    assert_eq!(query.outstanding_growth_bytes(), 0);
    assert_eq!(query.accounted_bytes(), 0);
}

#[test]
fn required_task_array_charges_once_in_a_full_pool_and_refunds_on_release() {
    use novarocks_memory::attribution::{
        ATTRIBUTION_TOKEN_BYTES, AttributingAllocator, binding::flush_current,
    };
    use std::alloc::{GlobalAlloc, Layout, System};

    let binding = limited_test_binding();
    let context = binding.memory_context();
    let query = context.query();
    query.pool().publish_capacity_bytes(1);
    let allocator = AttributingAllocator::new(System);
    let mut block = std::ptr::null_mut();
    let layout = Layout::array::<DriverKey>(64).unwrap();
    reserve_task_array::<DriverKey>(
        Some(&binding),
        64,
        0,
        0,
        "reserve test array",
        |additional| {
            assert_eq!(additional, 64);
            assert_eq!(query.outstanding_growth_bytes(), layout.size() as u64);
            // SAFETY: the layout is nonzero. Release the same block below.
            block = unsafe { allocator.alloc(layout) };
            assert!(!block.is_null());
            Ok(())
        },
    )
    .unwrap();
    flush_current();
    let accounted = query.accounted_bytes();
    let outstanding = query.outstanding_growth_bytes();
    // SAFETY: this is the original live allocation and its exact layout.
    unsafe { allocator.dealloc(block, layout) };
    flush_current();
    // The original block includes the allocator's record reference.
    assert_eq!(
        accounted,
        layout.size() as i64 + ATTRIBUTION_TOKEN_BYTES as i64
    );
    assert_eq!(outstanding, 0);
    assert_eq!(query.accounted_bytes(), 0);
    binding.check_publication().unwrap();
}

#[test]
fn wake_growth_keeps_another_tasks_original_allocation_report() {
    let binding = limited_test_binding();
    let peer = binding.clone().for_task(2).unwrap();
    let original = crate::runtime::query_memory::exceed_test_limit(&peer);
    let scheduler = crate::exec::pipeline::schedule::event_scheduler::EventScheduler::new();
    let failure = binding
        .run_attributed(|| scheduler.reserve_driver_slots(8, Some(&binding)))
        .unwrap()
        .unwrap_err();
    assert_eq!(original.failure_fact(), failure.failure_fact());
    use novarocks_execution_types::local_memory::LocalMemoryLimitFacts;
    let facts = |failure: &ExecutionFailure| {
        LocalMemoryLimitFacts::from_failure(failure.failure_fact(), failure.safe_detail().as_str())
            .unwrap()
    };
    assert_eq!(facts(&original), facts(&failure));
    novarocks_memory::attribution::binding::flush_current();
    assert_eq!(binding.memory_context().query().accounted_bytes(), 0);
}
