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
use super::*;
use novarocks_execution_types::QueryId;
use novarocks_execution_types::{AttemptId, StageId, TaskId};
use novarocks_memory::ExternalRef;
fn execution(attempt: u64) -> QueryExecutionId {
    QueryExecutionId::new(QueryId::new(97301, 97302), AttemptId::new(attempt).unwrap()).unwrap()
}
fn identity(attempt: u64) -> TaskIdentity {
    TaskIdentity::new(
        execution(attempt),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}

#[test]
fn pooled_task_binding_keeps_the_original_query_attempt_and_pool() {
    use crate::runtime::execution_runtime::test_execution_runtime;
    use novarocks_memory::{AttemptMemoryLimit, MemoryConsumer};

    let runtime = test_execution_runtime();
    let other_runtime = test_execution_runtime();
    let manager = runtime.memory_manager();
    let other = other_runtime.memory_manager();
    let query = manager
        .open_query(ExternalRef::new(97301, 97302), None)
        .unwrap();
    let scope = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Named("RuntimeFilter"),
        )
        .unwrap();
    assert!(matches!(
        QueryMemoryBinding::for_worker_context(execution(1), other, scope.clone()),
        Err(QueryMemoryBindingError::Authority(
            CapacityError::Invalid { .. }
        ))
    ));
    let binding = QueryMemoryBinding::for_worker_context(execution(1), manager, scope)
        .unwrap()
        .for_task(1)
        .unwrap();
    assert_eq!(binding.validate_task_runtime(identity(1), &runtime), Ok(()));
    assert_eq!(
        binding.validate_task_runtime(identity(2), &runtime),
        Err(QueryMemoryBindingError::TaskAttemptMismatch)
    );
    assert!(matches!(
        binding.validate_task_runtime(identity(1), &other_runtime),
        Err(QueryMemoryBindingError::Authority(
            CapacityError::Invalid { .. }
        ))
    ));
    assert_eq!(manager.pool().unwrap().accounted_bytes(), 0);
    runtime.shutdown_driver_execution().unwrap();
    other_runtime.shutdown_driver_execution().unwrap();
}

#[test]
fn driver_bindings_share_the_original_task_scope_without_growth() {
    use crate::exec::pipeline::driver::DriverBindings;
    use crate::runtime::task::io::NoopTaskEventSink;
    let binding = test_query_memory_binding(
        execution(1),
        crate::runtime::execution_runtime::test_memory_manager(),
    );
    let first =
        DriverBindings::new(Arc::new(NoopTaskEventSink)).with_query_memory(Some(binding.clone()));
    let second = DriverBindings::new(Arc::new(NoopTaskEventSink)).with_query_memory(Some(binding));
    let scope = first.query_memory().unwrap().memory_context();
    assert!(scope.same_context(second.query_memory().unwrap().memory_context()));
    assert_eq!(scope.query().outstanding_growth_bytes(), 0);
    assert_eq!(scope.query().accounted_bytes(), 0);
}

#[test]
fn mem_a1_actual_runtime_builder_and_driver_transport_validate_identity_before_use() {
    use crate::exec::pipeline::driver::{Driver, DriverBindings};
    use crate::runtime::execution_runtime::test_execution_runtime;
    use crate::runtime::task::io::NoopTaskEventSink;
    use crate::runtime::task::runtime_state::{RuntimeStateInputs, build_runtime_state};
    let runtime = test_execution_runtime();
    let binding = test_query_memory_binding(execution(1), runtime.memory_manager().clone());
    let record = binding.memory_context().record_ref();
    let inputs = |task: Option<TaskIdentity>, query: Option<QueryId>| RuntimeStateInputs {
        query_options: None,
        query_id: query,
        task_key: None,
        instance_ordinal: None,

        runtime_filter_session: None,
        execution_runtime: Some(runtime.clone()),
        query_memory: Some(binding.clone()),
        task_identity: task,
        task_control: task.map(crate::runtime::task_control::test_support::control_for),
        #[cfg(novarocks_dev_controls)]
        exchange_test_observer: None,
    };
    assert_eq!(
        build_runtime_state(inputs(Some(identity(2)), Some(execution(1).query_id())))
            .unwrap_err()
            .to_string()
            .as_str(),
        "query memory task attempt mismatch"
    );
    assert_eq!(
        build_runtime_state(inputs(None, Some(execution(1).query_id())))
            .unwrap_err()
            .to_string()
            .as_str(),
        "query memory binding requires task identity"
    );
    assert_eq!(
        build_runtime_state(inputs(Some(identity(1)), Some(QueryId::new(1, 2))))
            .unwrap_err()
            .to_string()
            .as_str(),
        "query memory invocation query identity mismatch"
    );
    let state =
        build_runtime_state(inputs(Some(identity(1)), Some(execution(1).query_id()))).unwrap();
    assert_eq!(
        state.query_memory().unwrap().memory_context().record_ref(),
        record
    );
    assert_eq!(
        state
            .as_ref()
            .clone()
            .query_memory()
            .unwrap()
            .memory_context()
            .record_ref(),
        record
    );
    let bindings = DriverBindings::new(Arc::new(NoopTaskEventSink))
        .with_query_memory(state.query_memory().cloned());
    assert_eq!(
        bindings
            .query_memory()
            .unwrap()
            .memory_context()
            .record_ref(),
        record
    );
    let driver = Driver::from_prepared(1, vec![], None, vec![], state.clone(), None, bindings);
    assert_eq!(
        driver.query_memory().unwrap().memory_context().record_ref(),
        record
    );
    let other = Driver::new(2, vec![], None, vec![], state, None);
    assert_eq!(
        other.query_memory().unwrap().memory_context().record_ref(),
        record
    );
    assert_eq!(
        binding.memory_context().query().outstanding_growth_bytes(),
        0
    );
}

#[test]
fn unprofiled_instances_group_current_usage_but_keep_independent_peaks() {
    let task = limited_test_binding().for_task(7).unwrap();
    let first = task.clone().for_operator("HashAggregationOperator", None);
    let second = task.clone().for_operator("HashAggregationOperator", None);
    let first = first.operator_memory_context().unwrap();
    let second = second.operator_memory_context().unwrap();
    assert_eq!(first.peak_bytes(), Some(0));
    let mut a = first.context().unwrap().growth();
    let mut b = second.context().unwrap().growth();
    a.set_bytes(1024).unwrap();
    b.set_bytes(2048).unwrap();
    b.set_bytes(512).unwrap();
    let top = task.memory_context().query().top_consumers();
    assert_eq!(top.len(), 1);
    assert_eq!(
        top[0].consumer,
        MemoryConsumer::Named("HashAggregationOperator")
    );
    assert_eq!(top[0].bytes, 1536);
    assert_eq!(first.peak_bytes(), Some(1024));
    assert_eq!(second.peak_bytes(), Some(2048));
    drop((a, b));
    assert!(task.memory_context().query().top_consumers().is_empty());
}

#[test]
fn build_storage_stays_in_the_query_until_the_last_stage_reference_exits() {
    use novarocks_memory::attribution::AttributingAllocator;
    use std::alloc::{GlobalAlloc, Layout, System};

    let task = limited_test_binding().for_task(7).unwrap();
    let builder = task.clone().for_operator("HashBuilderOperator", None);
    let stage = builder.open_stage_context("HashBuilderOperator").unwrap();
    let probe = stage.clone();
    let query = task.memory_context().query();
    let layout = Layout::new::<[u8; 1024]>();
    let allocator = AttributingAllocator::new(System);
    // SAFETY: nonzero allocation freed exactly once below with its original layout.
    let ptr = stage.run(|| unsafe { allocator.alloc(layout) }).unwrap();
    assert!(!ptr.is_null());
    drop((builder, stage));
    assert_eq!(query.accounted_bytes(), 1032);
    assert_eq!(
        query.top_consumers()[0].consumer,
        MemoryConsumer::Named("HashBuilderOperator")
    );
    drop(probe);
    assert_eq!(query.accounted_bytes(), 0);
    assert_eq!(query.pool().accounted_bytes(), 1032);
    // SAFETY: the original allocation is still live after transfer to residual.
    unsafe { allocator.dealloc(ptr, layout) };
    assert_eq!(query.pool().accounted_bytes(), 0);
}
