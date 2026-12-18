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
use novarocks_execution_types::{AttemptId, QueryId};
use novarocks_memory::{AttemptMemoryLimit, LocalMemoryManager};

fn execution(attempt: u64) -> QueryExecutionId {
    QueryExecutionId::new(
        QueryId::new(97_201, 97_202),
        AttemptId::new(attempt).unwrap(),
    )
    .unwrap()
}

#[test]
fn a_foreign_pool_cannot_grant_the_original_type_construction_or_task_memory() {
    let original = crate::worker_test_support::test_local_memory();
    let other = crate::worker_test_support::test_local_memory();
    let owner = RpcQueryContextRuntime::new(original);
    let foreign = RpcQueryContextRuntime::new(other);
    let context = owner
        .establish_query_resources(execution(45), None)
        .unwrap();
    assert!(matches!(
        foreign.validate_type_construction(&context, None),
        Err(RpcTaskAdmissionError::ForeignMemoryPool)
    ));
    assert!(matches!(
        foreign.prepare_query_memory_typed(&context, None),
        Err(RpcTaskAdmissionError::ForeignMemoryPool)
    ));
    assert_eq!(context.active_tasks(), 0);
}

#[test]
fn original_query_freezes_the_effective_worker_limit_for_later_tasks() {
    let request = QueryMemoryRequest {
        query_memory_limit_per_node_bytes: Some(96 << 20),
    };
    for (administrator, expected_limit) in [(64 << 20, 64 << 20), (128 << 20, 96 << 20)] {
        let manager =
            Arc::new(LocalMemoryManager::for_worker(256 << 20, 0, administrator).unwrap());
        let runtime = RpcQueryContextRuntime::new(manager.clone());
        let context = runtime
            .establish_node_execution_query_resources(
                execution(39),
                request,
                &Arc::new(AttemptMemoryLimit::new()),
            )
            .unwrap();
        let query = context.memory_binding().memory_context().query();
        assert_eq!(query.limit_bytes(), expected_limit);
        let equivalent = QueryMemoryRequest {
            query_memory_limit_per_node_bytes: Some(expected_limit as i64),
        };
        let original = runtime
            .prepare_query_memory_typed(&context, equivalent)
            .unwrap();
        assert!(
            original
                .binding()
                .memory_context()
                .query()
                .same_query(query)
        );
        drop(original);
        for changed in [Some(0), Some(32 << 20)] {
            assert!(matches!(
                runtime.prepare_query_memory_typed(
                    &context,
                    QueryMemoryRequest {
                        query_memory_limit_per_node_bytes: changed,
                    },
                ),
                Err(RpcTaskAdmissionError::QueryMemoryLimitPerNodeMismatch),
            ));
        }
        assert_eq!(context.active_tasks(), 0);
    }
}

#[test]
fn zero_query_limit_rejects_allocations_and_negative_requests_fail_admission() {
    use novarocks_memory::{GrowthError, attribution::AttributingAllocator};
    use std::alloc::{GlobalAlloc, Layout, System};

    let request = QueryMemoryRequest {
        query_memory_limit_per_node_bytes: Some(0),
    };
    let manager = Arc::new(LocalMemoryManager::for_worker(128 << 20, 0, 64 << 20).unwrap());
    let runtime = RpcQueryContextRuntime::new(manager.clone());
    let attempt = Arc::new(AttemptMemoryLimit::new());
    assert!(matches!(
        runtime.establish_node_execution_query_resources(
            execution(40),
            QueryMemoryRequest {
                query_memory_limit_per_node_bytes: Some(-1),
            },
            &attempt,
        ),
        Err(RpcTaskAdmissionError::InvalidLimit(-1))
    ));
    assert_eq!(manager.live_queries(), 0);
    assert_eq!(manager.observation_metadata_bytes(), 0);
    let context = runtime
        .establish_node_execution_query_resources(execution(40), request, &attempt)
        .unwrap();
    assert!(manager.observation_metadata_bytes() > 0);
    let scope = context.memory_binding().memory_context();
    assert_eq!(scope.query().limit_bytes(), 0);
    let mut growth = scope.growth();
    growth.set_bytes(0).unwrap();
    assert_eq!(growth.remaining_bytes(), 0);
    assert!(matches!(
        scope.growth().set_bytes(1),
        Err(GrowthError::QueryLimit {
            allocated: 0,
            limit: 0,
            ..
        })
    ));
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(512, 8).unwrap();
    scope
        .run(|| unsafe {
            let pointer = allocator.alloc(layout);
            assert!(!pointer.is_null());
            assert_eq!(scope.check_limit().unwrap_err().limit_bytes, 0);
            allocator.dealloc(pointer, layout);
        })
        .unwrap();
    assert_eq!(scope.query().accounted_bytes(), 0);
    assert!(matches!(
        runtime.validate_type_construction(
            &context,
            QueryMemoryRequest {
                query_memory_limit_per_node_bytes: None,
            }
        ),
        Err(RpcTaskAdmissionError::QueryMemoryLimitPerNodeMismatch),
    ));
}
