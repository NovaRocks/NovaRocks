// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use super::*;
use crate::runtime::query_memory::QueryMemoryBinding;
use crate::runtime::runtime_state::{RuntimeErrorState, RuntimeState};
use novarocks_memory::{AccountKind, AuthorityConfig, ExternalRef, MemoryAuthority};
use novarocks_types::{
    QueryId,
    identity::{AttemptId, QueryExecutionId},
};

mod custody;
mod invocation;
mod wrappers;

fn bound() -> QueryMemoryBinding {
    let mut cfg = AuthorityConfig::new(131072, 65536, 65536);
    cfg.max_accounts = 32;
    cfg.max_active_owners = 4;
    cfg.metadata_budget_bytes = 16 * 1024;
    let authority = Arc::new(MemoryAuthority::new(cfg).unwrap());
    bind(authority)
}
fn bind(authority: Arc<MemoryAuthority>) -> QueryMemoryBinding {
    let account = authority
        .create_account(AccountKind::Work, ExternalRef::NONE)
        .unwrap();
    let execution =
        QueryExecutionId::new(QueryId::new(37, 301), AttemptId::new(1).unwrap()).unwrap();
    QueryMemoryBinding::try_new(execution, authority, account).unwrap()
}
fn control(
    binding: Option<&QueryMemoryBinding>,
    error: Arc<RuntimeErrorState>,
) -> RuntimeKernelControl {
    let state = RuntimeState::default().with_query_memory(binding.cloned());
    let mut control = RuntimeKernelControl::new(error);
    control.bind_runtime_memory(&state);
    control
}

#[test]
fn runtime_scalar_scope_lends_only_the_original_frame_allocator() {
    use crate::runtime::mem_tracker::MemTracker;

    let mut control = RuntimeKernelControl::new(Arc::default());
    let mut foreign = RuntimeKernelControl::new(Arc::default());
    let tracker = MemTracker::new_root("comparison frame");
    control.bind_mem_tracker(Arc::clone(&tracker));
    foreign.bind_mem_tracker(Arc::clone(&tracker));
    let actual = control.allocator().unwrap();
    let different_host = foreign.allocator().unwrap();
    let scope = RuntimeScalarMemoryScope::new(&control);
    assert!(scope.validate_frame_allocator(Some(&actual)).is_ok());
    for allocator in [None, Some(&different_host)] {
        assert!(matches!(
            scope.validate_frame_allocator(allocator),
            Err(KernelFailure::InvalidProgram(_))
        ));
    }
    assert_eq!(tracker.current(), 0);
}

#[test]
fn runtime_scalar_scope_preserves_the_body_result_without_a_query_binding() {
    let control = RuntimeKernelControl::new(Arc::default());
    let mut scope = RuntimeScalarMemoryScope::new(&control);
    let host: &mut dyn ScalarCallHost<Refusal = Infallible> = &mut scope;
    let mut calls = Vec::new();
    let original = KernelFailure::Internal(KernelDiagnostic::new("original kernel failure"));
    for phase in [ScalarCallPhase::Preparation, ScalarCallPhase::Body] {
        let result = host.run_admitted(phase, ScalarCallRequestFacts::new(1024, 1), &mut || {
            calls.push(phase);
            match phase {
                ScalarCallPhase::Preparation => Ok(()),
                ScalarCallPhase::Body => Err(ScalarCallFailure::Kernel(original.clone())),
            }
        });
        match phase {
            ScalarCallPhase::Preparation => result.unwrap(),
            ScalarCallPhase::Body => {
                assert_eq!(result, Err(ScalarCallFailure::Kernel(original.clone())))
            }
        }
    }
    assert_eq!(calls, [ScalarCallPhase::Preparation, ScalarCallPhase::Body]);
}
