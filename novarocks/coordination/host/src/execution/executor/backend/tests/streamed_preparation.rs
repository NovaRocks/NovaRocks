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
use crate::execution::{BackendLogicalExecutionSeed, LogicalBackendOpenRequest};

#[tokio::test]
async fn streamed_cut_retains_original_producer_after_preparation_exits() {
    let (control, work, stage, binding) = owned_consumer_computation();
    let scope = work.owner.scope();
    let cancellation = scope.cancellation().unwrap();
    let description = crate::execution::test_plan::Plan::completion([65; 16]);
    let drops = Arc::new(AtomicUsize::new(0));
    let seed = BackendLogicalExecutionSeed::issue(
        crate::execution_plan::ExecutionPlanFacts::plan_identity(description.as_ref()),
        RetiringOriginalPreparation {
            drops: drops.clone(),
            _window: binding.window_alias(),
        },
    );
    let (open, accepted) = LogicalBackendOpenRequest::issue(
        execution(1),
        description,
        scope.id(),
        cancellation.clone(),
        seed,
    );
    let mut session = accepted.accept(open.bind().unwrap()).unwrap();
    let mut capacity: Option<Box<dyn crate::delivery::ResultCapacity>> = Some(binding.retain());
    let streamed_computation = capacity.as_ref().unwrap().streamed_producer();
    session.set_result_capacity_in(&mut capacity);
    let body = Arc::new(AsyncMutex::new(OriginalBackendPreparation {
        session: Some(session),
        streamed_computation,
        ..OriginalBackendPreparation::default()
    }));
    let mut registry = crate::execution::LogicalExecutionRuntimeRegistry::new();
    let handle = registry.handle();
    let mut reservation = handle.reserve(execution(1), vec![]).unwrap();
    let registration = reservation.runtime_registration();
    let initial = AttemptActivationIdentity::from_parts(
        reservation.actor_instance().get(),
        execution(1),
        activation().generation(),
    );
    let backend = BackendExecutor::new(
        Arc::new(UnboundInstalledAttemptPort),
        body.clone(),
        Weak::new(),
        handle,
        registration,
        initial,
        Arc::new(schedule()),
        Arc::new(FixedClock(MonotonicInstant::ORIGIN)),
        cancellation,
    );
    use crate::delivery::RelayBackend;
    let source = binding.probe();
    let before = backend.streamed_computation_cut_handle().await.unwrap();
    assert!(source.begin().is_ok());
    assert!(matches!(
        backend.execute(BackendEffect::RetirePreparation).await,
        BackendFact::Applied
    ));
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    let after = backend
        .streamed_computation_cut_handle()
        .await
        .expect("the same producer must remain reachable after actual preparation retirement");
    assert!(source.begin().is_ok());
    let retirement = after(initial, root());
    assert!(matches!(
        source.begin(),
        Err(novarocks_workload_control::WorkError::Conflict)
    ));
    retirement.await.unwrap();
    drop(before);

    drop((backend, body, binding, reservation));
    registry
        .shutdown_until(Instant::now() + Duration::from_secs(1))
        .await
        .unwrap();
    stage.complete();
    work.business.release();
    work.owner.complete();
    assert_eq!(control.snapshot().result_windows.held_positions[2], 0);
}
