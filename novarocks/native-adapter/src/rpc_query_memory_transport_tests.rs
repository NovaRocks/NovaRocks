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
use novarocks_memory::{AuthorityConfig, CapacityError};
use novarocks_types::{QueryId, identity::AttemptId};

fn authority(max_accounts: u32) -> Arc<MemoryAuthority> {
    let mut cfg = AuthorityConfig::new(1 << 30, 1 << 29, 1 << 29);
    cfg.max_accounts = max_accounts;
    cfg.max_active_owners = 32;
    cfg.metadata_budget_bytes = 1 << 20;
    Arc::new(MemoryAuthority::new(cfg).unwrap())
}
fn execution(attempt: u64) -> QueryExecutionId {
    QueryExecutionId::new(QueryId::new(97201, 97202), AttemptId::new(attempt).unwrap()).unwrap()
}
fn admission(
    runtime: &RpcQueryContextRuntime,
    context: &Arc<ParticipationResources>,
    limit: Option<i64>,
) -> Result<RpcTaskAdmissionResources, String> {
    let memory = runtime
        .prepare_query_memory_typed(context, limit)
        .map_err(|error| error.to_string())?;
    Ok(runtime.prepare_admission_with_memory(UniqueId::new(97203, 97204), memory, None))
}
#[test]
fn mem_a1_v2_none_creates_real_account_without_local_policy_or_grant() {
    let authority = authority(32);
    let runtime = RpcQueryContextRuntime::new_fixture(authority.clone());
    let before = authority.root().committed_bytes();
    let context = runtime
        .establish_query_resources(execution(1), None)
        .unwrap();
    let resources = admission(&runtime, &context, None).unwrap();
    let memory = resources
        .query_memory()
        .expect("admission always binds query ownership");
    assert_eq!(memory.execution(), execution(1));
    assert_eq!(memory.account().snapshot().policy_limit_bytes, None);
    assert_eq!(memory.account().snapshot().granted_bytes, 0);
    assert_eq!(authority.live_accounts(), 2);
    assert_eq!(
        authority.root().committed_bytes(),
        before + novarocks_memory::ACCOUNT_METADATA_BYTES
    );
}
#[test]
fn mem_a1_v2_none_real_metadata_refusal_keeps_typed_cause_and_full_legacy_text() {
    let authority = authority(1);
    let runtime = RpcQueryContextRuntime::new_fixture(authority.clone());
    let before = authority.root().committed_bytes();
    let error = runtime
        .establish_query_resources(execution(1), None)
        .err()
        .expect("root occupies the real account registry");
    assert!(matches!(
        &error,
        RpcTaskAdmissionError::MemoryAccount(QueryMemoryAccountError::Capacity(
            CapacityError::MetadataExhausted { .. }
        ))
    ));
    let full = error.to_string();
    assert!(
        full.starts_with("create query memory account: memory request refused: MetadataExhausted")
    );
    assert_eq!(
        runtime
            .establish_query_resources(execution(1), None)
            .err()
            .unwrap()
            .to_string(),
        full
    );
    assert_eq!(authority.root().committed_bytes(), before);
    assert_eq!(authority.live_accounts(), 1);
}
#[test]
fn mem_a1_installed_account_is_carried_without_erasing_policy_or_granting_work() {
    let authority = authority(32);
    let runtime = RpcQueryContextRuntime::new_fixture(authority);
    let context = runtime
        .establish_query_resources(execution(1), Some(8192))
        .unwrap();
    let first = admission(&runtime, &context, Some(8192)).unwrap();
    let memory = first.query_memory().unwrap();
    let account = memory.account().id();
    assert_eq!(memory.account().snapshot().policy_limit_bytes, Some(8192));
    assert_eq!(memory.account().snapshot().granted_bytes, 0);
    let none = admission(&runtime, &context, None).unwrap();
    assert_eq!(none.query_memory().unwrap().account().id(), account);
    assert_eq!(
        none.query_memory()
            .unwrap()
            .account()
            .snapshot()
            .policy_limit_bytes,
        Some(8192)
    );
    let other_context = runtime
        .establish_query_resources(execution(2), None)
        .unwrap();
    let other = admission(&runtime, &other_context, None).unwrap();
    let other = other.query_memory().unwrap();
    assert_ne!(other.account().id(), account);
    assert_eq!(other.account().snapshot().policy_limit_bytes, None);
    assert_eq!(other.account().snapshot().granted_bytes, 0);
}
#[test]
fn mem_a1_owner_creation_keeps_actual_typed_metadata_cause_and_legacy_text() {
    let authority = authority(1);
    let runtime = RpcQueryContextRuntime::new_fixture(authority.clone());
    let error = runtime
        .establish_query_resources(execution(1), None)
        .err()
        .unwrap();
    let RpcTaskAdmissionError::MemoryAccount(original) = &error else {
        panic!("the real account owner must preserve its typed refusal")
    };
    assert!(matches!(
        original,
        QueryMemoryAccountError::Capacity(CapacityError::MetadataExhausted { .. })
    ));
    assert_eq!(error.to_string(), original.to_string());
    assert!(
        std::error::Error::source(&error)
            .unwrap()
            .is::<QueryMemoryAccountError>()
    );
    assert_eq!(
        authority.live_accounts(),
        1,
        "refused ownership leaves no replacement context or account"
    );
}
#[test]
fn mem_a1_backend_binder_checks_actual_owner_attempt_and_authority() {
    let authority = authority(32);
    let runtime = RpcQueryContextRuntime::new_fixture(authority.clone());
    let context = runtime
        .establish_query_resources(execution(1), Some(8192))
        .unwrap();
    let owner = novarocks_execution::runtime::participation_resources::QueryMemoryAccount::new(
        context.execution(),
        context.memory_binding().account().clone(),
    );
    assert!(matches!(
        owner.clone().bind(execution(2), authority.clone()),
        Err(QueryMemoryBindingError::OwnerAttemptMismatch)
    ));
    assert!(matches!(
        owner.clone().bind(execution(1), self::authority(32)),
        Err(QueryMemoryBindingError::Authority(CapacityError::Invalid {
            detail: "account belongs to another authority"
        }))
    ));
    assert_eq!(
        owner.bind(execution(1), authority).unwrap().execution(),
        execution(1)
    );
}
#[test]
fn mem_a1_v2_none_then_some_then_none_keeps_the_real_context_owner_and_policy() {
    let runtime = RpcQueryContextRuntime::new_fixture(authority(32));
    let context = runtime
        .establish_query_resources(execution(1), None)
        .unwrap();
    let first = admission(&runtime, &context, None).unwrap();
    let id = first.query_memory().unwrap().account().id();
    let limited = admission(&runtime, &context, Some(8192)).unwrap();
    assert_eq!(limited.query_memory().unwrap().account().id(), id);
    assert_eq!(
        limited
            .query_memory()
            .unwrap()
            .account()
            .snapshot()
            .policy_limit_bytes,
        Some(8192)
    );
    let again = admission(&runtime, &context, None).unwrap();
    assert_eq!(again.query_memory().unwrap().account().id(), id);
    assert_eq!(
        again
            .query_memory()
            .unwrap()
            .account()
            .snapshot()
            .policy_limit_bytes,
        Some(8192)
    );
    assert_eq!(
        again
            .query_memory()
            .unwrap()
            .account()
            .snapshot()
            .granted_bytes,
        0
    );
}
#[test]
fn mem_a1_v2_owner_release_waits_for_actual_task_and_account_retirement() {
    let authority = authority(32);
    let runtime = RpcQueryContextRuntime::new_fixture(authority.clone());
    let before = authority.root().committed_bytes();
    let context = runtime
        .establish_query_resources(execution(1), None)
        .unwrap();
    let weak = Arc::downgrade(&context);
    let resources = admission(&runtime, &context, None).unwrap();
    let held = resources.query_memory().unwrap().clone();
    drop(context);
    assert_eq!(
        weak.upgrade().unwrap().active_tasks(),
        1,
        "the actual Task guard keeps its context"
    );
    drop(resources);
    assert!(
        weak.upgrade().is_none(),
        "the Task exit releases its original guard"
    );
    assert_eq!(authority.live_accounts(), 2);
    assert_eq!(held.account().snapshot().granted_bytes, 0);
    assert!(!held.account().is_retired());
    let account = held.account().clone();
    drop(held);
    assert_eq!(authority.live_accounts(), 2);
    account
        .retire(&novarocks_memory::TeardownEvidence {
            tasks_exited: true,
            operators_destroyed: true,
            io: &[],
            now_ns: 0,
        })
        .unwrap();
    assert_eq!(authority.live_accounts(), 1);
    drop(account);
    assert_eq!(authority.root().committed_bytes(), before);
}
#[test]
fn mem_a1_v2_owner_release_is_not_funded_domain_teardown_evidence() {
    let authority = authority(32);
    let runtime = RpcQueryContextRuntime::new_fixture(authority.clone());
    let context = runtime
        .establish_query_resources(execution(1), None)
        .unwrap();
    let resources = admission(&runtime, &context, None).unwrap();
    let domain = resources
        .query_memory()
        .unwrap()
        .account()
        .create_domain(1024)
        .unwrap();
    drop(resources);
    drop(context);
    assert!(!domain.lane().affiliation().is_retired());
    assert_eq!(domain.snapshot().authorized, 1024);
    // Only this inactive no-payload domain's actual local exit is observed.
    domain.stop_producing().unwrap();
    drop(domain);
    assert!(authority.maintain(64).complete);
    assert_eq!(authority.live_accounts(), 1);
}
#[test]
fn fragment_query_early_type_binding_and_later_admission_consume_same_account() {
    let authority = authority(32);
    let runtime = RpcQueryContextRuntime::new_fixture(authority.clone());
    let context = runtime
        .establish_query_resources(execution(37), None)
        .unwrap();
    let tracker = runtime
        .type_construction_tracker(&context, Some(1 << 20))
        .unwrap();
    let early = runtime
        .prepare_query_memory_typed(&context, Some(1 << 20))
        .unwrap();
    let account = early.binding().account().id();
    let other = runtime.prepare_query_memory_typed(&context, None).unwrap();
    assert_eq!(other.binding().account().id(), account);
    assert_eq!(
        other.binding().account().snapshot().policy_limit_bytes,
        Some(1 << 20)
    );
    assert!(Arc::ptr_eq(other.binding().authority(), &authority));
    assert!(Arc::ptr_eq(&tracker, &context.tracker()));
    assert_eq!(context.active_tasks(), 2);
    drop(other);
    assert_eq!(context.active_tasks(), 1);
    assert_eq!(context.memory_binding().account().id(), account);
    let admission = runtime.prepare_admission_with_memory(UniqueId::new(37, 1), early, None);
    assert_eq!(admission.query_memory().unwrap().account().id(), account);
    assert_eq!(
        admission
            .query_memory()
            .unwrap()
            .account()
            .snapshot()
            .granted_bytes,
        0
    );
    assert!(Arc::ptr_eq(&admission.query_mem_tracker(), &tracker));
    drop(admission);
    assert_eq!(context.active_tasks(), 0);
}
#[test]
fn fragment_query_refused_early_type_memory_does_not_create_a_task_guard() {
    let runtime = RpcQueryContextRuntime::new_fixture(authority(32));
    let context = runtime
        .establish_query_resources(execution(38), Some(1024))
        .unwrap();
    assert!(matches!(
        runtime.prepare_query_memory_typed(&context, Some(2048)),
        Err(RpcTaskAdmissionError::Limit(_))
    ));
    assert_eq!(context.active_tasks(), 0);
    assert_eq!(context.tracker().limit(), 1024);
    assert_eq!(
        context
            .memory_binding()
            .account()
            .snapshot()
            .policy_limit_bytes,
        Some(1024)
    );
    let original = runtime.prepare_query_memory_typed(&context, None).unwrap();
    assert_eq!(context.active_tasks(), 1);
    drop(original);
    assert_eq!(context.active_tasks(), 0);
}

#[test]
fn original_query_freezes_the_effective_worker_limit_for_later_tasks() {
    let request = QueryMemoryRequest {
        work_bytes: None,
        node_query_bytes: Some(96 << 20),
    };
    for (administrator, expected_limit) in [(64 << 20, 64 << 20), (128 << 20, 96 << 20)] {
        let manager =
            Arc::new(LocalMemoryManager::for_worker(256 << 20, 0, administrator).unwrap());
        let runtime = RpcQueryContextRuntime::new(authority(32), manager.clone());
        let context = runtime
            .establish_pooled_resources(
                &manager,
                execution(39),
                request,
                &Arc::new(AttemptMemoryLimit::new()),
            )
            .unwrap();
        let query = context.memory_binding().memory_scope().unwrap().query();
        assert_eq!(query.limit_bytes(), expected_limit);
        let equivalent = QueryMemoryRequest {
            node_query_bytes: Some(expected_limit as i64),
            ..request
        };
        let original = runtime
            .prepare_query_memory_typed(&context, equivalent)
            .unwrap();
        assert!(
            original
                .binding()
                .memory_scope()
                .unwrap()
                .query()
                .same_query(query)
        );
        drop(original);
        for changed in [Some(0), Some(32 << 20)] {
            assert!(matches!(
                runtime.prepare_query_memory_typed(
                    &context,
                    QueryMemoryRequest {
                        node_query_bytes: changed,
                        ..request
                    },
                ),
                Err(RpcTaskAdmissionError::NodeQueryMemoryMismatch),
            ));
        }
        assert_eq!(context.active_tasks(), 0);
    }
}

#[test]
fn zero_query_limit_rejects_allocations_and_negative_requests_fail_admission() {
    use novarocks_memory::{PrepaidMemoryError, attribution::AttributingAllocator};
    use std::alloc::{GlobalAlloc, Layout, System};

    let request = QueryMemoryRequest {
        work_bytes: None,
        node_query_bytes: Some(0),
    };
    let observation = authority(32);
    let manager = Arc::new(LocalMemoryManager::for_worker(128 << 20, 0, 64 << 20).unwrap());
    let runtime = RpcQueryContextRuntime::new(observation.clone(), manager.clone());
    let attempt = Arc::new(AttemptMemoryLimit::new());
    assert!(matches!(
        runtime.establish_pooled_resources(
            &manager,
            execution(40),
            QueryMemoryRequest {
                node_query_bytes: Some(-1),
                ..request
            },
            &attempt,
        ),
        Err(RpcTaskAdmissionError::InvalidLimit(-1))
    ));
    assert_eq!(manager.live_queries(), 0);
    assert_eq!(observation.live_accounts(), 1);
    let context = runtime
        .establish_pooled_resources(&manager, execution(40), request, &attempt)
        .unwrap();
    assert_eq!(observation.live_accounts(), 1);
    let scope = context.memory_binding().memory_scope().unwrap();
    assert_eq!(scope.query().limit_bytes(), 0);
    assert_eq!(scope.try_prepaid(0).unwrap().bytes(), 0);
    assert!(matches!(
        scope.try_prepaid(1),
        Err(PrepaidMemoryError::QueryLimit {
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
        runtime.type_construction_tracker(
            &context,
            QueryMemoryRequest {
                node_query_bytes: None,
                ..request
            }
        ),
        Err(RpcTaskAdmissionError::NodeQueryMemoryMismatch),
    ));
}
