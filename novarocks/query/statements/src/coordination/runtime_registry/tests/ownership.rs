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

//! Registry/backend-return component contracts only. The shared runtime
//! helper explicitly supplies a passive exit; no test here proves AP
//! success or a real FA Scope exit. Those obligations remain in the
//! accompanying migration manifest and actual installed-source tests.
use super::super::*;
use super::{install_backend_component_runtime, install_backend_component_runtime_for_original};
use crate::coordination::backend_active_custody::{
    BackendActivationReturnObligation, PendingBackendCleanupRefusal,
};
use novarocks_coordination_types::AttemptActivationIdentity;
use novarocks_execution_types::AttemptId;
use novarocks_execution_types::TaskIdentity;
use novarocks_execution_types::{StageId, TaskId};
use std::future::Future;
use std::sync::atomic::AtomicBool;
use std::task::{Context, Wake, Waker};
use std::time::Duration;

fn execution(tag: u64) -> QueryExecutionId {
    QueryExecutionId::new(QueryId::new(91, tag as i64), AttemptId::new(1).unwrap()).unwrap()
}
fn node_execution(execution: QueryExecutionId) -> NodeExecutionRef {
    NodeExecutionRef::new(
        execution,
        novarocks_cluster_types::testkit::coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}
fn root(node_execution: NodeExecutionRef) -> TaskIdentity {
    TaskIdentity::new(
        node_execution.query_execution_id(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        node_execution.worker_process_id(),
    )
}
fn borrowed(original: &LogicalExecutionRegistration) -> LogicalExecutionRegistration {
    LogicalExecutionRegistration {
        registry_id: original.registry_id,
        initial_execution: original.initial_execution,
        generation: original.generation,
    }
}
fn original_return(
    registry: &LogicalExecutionRuntimeRegistryHandle,
    registration: &LogicalExecutionRegistration,
    activation: AttemptActivationIdentity,
    node_execution: NodeExecutionRef,
) -> BackendActivationReturnObligation {
    let mut reservation = registry
        .reserve_active_backend_owner(registration, activation.execution(), &[node_execution])
        .unwrap();
    let mut pending = None;
    reservation.receive_activated_in(
        &mut pending,
        crate::api::ActivatedAttempt::completion(activation),
    );
    reservation
        .stage_activated_in(activation, root(node_execution), &mut pending)
        .unwrap();
    let (returned, rows) = reservation.finish_activated_in(&mut pending).unwrap();
    assert!(pending.is_none() && rows.is_none());
    returned
}
#[derive(Default)]
struct WakeFlag(AtomicBool);
impl Wake for WakeFlag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

#[tokio::test]
async fn pending_cleanup_reclaims_same_staged_return_during_close_without_new_reservation() {
    let mut registry = LogicalExecutionRuntimeRegistry::new();
    let exact = execution(982);
    let member = node_execution(exact);
    let source = OriginalLogicalExit::new();
    let observer =
        crate::coordination::original_exit::LogicalExecutionExitObserver::new(source.clone());
    let handle = registry.handle();
    let (registration, activation, release) = install_backend_component_runtime_for_original(
        &handle,
        exact,
        vec![member],
        Some(source.clone()),
    );
    let reservation = handle
        .reserve_active_backend_owner(&registration, exact, &[member])
        .unwrap();
    let mut body = source.backend.lock().await;
    reservation.receive_activated_in(
        &mut body.pending_activated,
        crate::api::ActivatedAttempt::completion(activation),
    );
    reservation
        .stage_activated_in(activation, root(member), &mut body.pending_activated)
        .unwrap();
    let address = body
        .pending_activated
        .as_ref()
        .unwrap()
        .staged_slot_address()
        .unwrap();
    drop(reservation);
    assert_eq!(handle.active_backend_custody_count(), 1);
    assert_eq!(observer.view().unwrap().pending_backend_returns(), 1);
    let foreign = OriginalLogicalExit::new();
    for wrong_body in [false, true] {
        let (original, backend) = if wrong_body {
            (&source, &foreign.backend)
        } else {
            (&foreign, &source.backend)
        };
        assert!(matches!(
            handle.take_pending_backend_for_cleanup(
                &registration,
                original,
                backend,
                &mut body.pending_activated,
            ),
            Err(PendingBackendCleanupRefusal::ForeignSource)
        ));
        assert_eq!(
            body.pending_activated
                .as_ref()
                .unwrap()
                .staged_slot_address(),
            Some(address)
        );
    }
    handle.begin_shutdown();
    assert!(matches!(
        handle.reserve_active_backend_owner(&registration, exact, &[member]),
        Err(LogicalExecutionRuntimeRegistryError::RegistryClosing)
    ));
    let (mut returned, rows) = handle
        .take_pending_backend_for_cleanup(
            &registration,
            &source,
            &source.backend,
            &mut body.pending_activated,
        )
        .unwrap();
    assert!(rows.is_none() && body.pending_activated.is_none());
    assert_eq!(handle.active_backend_custody_count(), 1);
    assert_eq!(
        observer.view().unwrap().pending_backend_returns(),
        1,
        "adoption reserves no second slot"
    );
    assert!(matches!(
        handle.take_pending_backend_for_cleanup(
            &registration,
            &source,
            &source.backend,
            &mut body.pending_activated,
        ),
        Err(PendingBackendCleanupRefusal::NotStaged)
    ));
    drop(body);
    // This task-free completion fixture models the exact original return
    // author after its independently supplied local-exit qualification.
    // It does not synthesize a Backend owner, future, AP or Scope proof.
    let changed = returned.retire_local();
    changed.notify_waiters();
    assert_eq!(handle.active_backend_custody_count(), 0);
    assert_eq!(observer.view().unwrap().pending_backend_returns(), 0);
    drop(returned);
    release();
    handle
        .join_and_retire(borrowed(&registration))
        .await
        .unwrap();
    assert_eq!(handle.entry_count(), 0);
    registry
        .shutdown_until(Instant::now() + Duration::from_secs(1))
        .await
        .unwrap();
}

#[tokio::test]
async fn same_shutdown_wait_resumes_when_original_backend_return_notifies_after_metadata() {
    let mut registry = LogicalExecutionRuntimeRegistry::new();
    let exact = execution(983);
    let member = node_execution(exact);
    let source = OriginalLogicalExit::new();
    let observer =
        crate::coordination::original_exit::LogicalExecutionExitObserver::new(source.clone());
    let handle = registry.handle();
    let (registration, activation, release) = install_backend_component_runtime_for_original(
        &handle,
        exact,
        vec![member],
        Some(source.clone()),
    );
    let mut returned = original_return(&handle, &registration, activation, member);
    release(); // Explicit scripted runtime exit, not Backend closure.
    let flag = Arc::new(WakeFlag::default());
    let wake = Waker::from(flag.clone());
    let mut cx = Context::from_waker(&wake);
    let mut wait = Box::pin(registry.shutdown_until(Instant::now() + Duration::from_secs(60)));
    assert!(wait.as_mut().poll(&mut cx).is_pending());
    assert_eq!(handle.active_backend_custody_count(), 1);
    assert!(handle.lock().entries.contains_key(&exact.query_id()));
    flag.0.store(false, Ordering::Release);
    let progress = returned.retire_local();
    assert_eq!(observer.view().unwrap().pending_backend_returns(), 0);
    assert_eq!(handle.active_backend_custody_count(), 0);
    progress.notify_waiters();
    assert!(
        flag.0.load(Ordering::Acquire),
        "same pending shutdown receives original progress"
    );
    wait.await.unwrap();
    drop(returned);
    assert_eq!(handle.entry_count(), 0);
}

#[tokio::test]
async fn same_explicit_retirement_wait_keeps_registration_until_original_backend_return() {
    let mut registry = LogicalExecutionRuntimeRegistry::new();
    let exact = execution(984);
    let member = node_execution(exact);
    let source = OriginalLogicalExit::new();
    let observer =
        crate::coordination::original_exit::LogicalExecutionExitObserver::new(source.clone());
    let handle = registry.handle();
    let (registration, activation, release) = install_backend_component_runtime_for_original(
        &handle,
        exact,
        vec![member],
        Some(source.clone()),
    );
    let mut returned = original_return(&handle, &registration, activation, member);
    release();
    let mut wait = Box::pin(handle.join_and_retire(borrowed(&registration)));
    assert!(futures::poll!(wait.as_mut()).is_pending());
    assert_eq!(handle.active_backend_custody_count(), 1);
    assert!(handle.lock().entries.contains_key(&exact.query_id()));
    let progress = returned.retire_local();
    progress.notify_waiters();
    wait.await.unwrap();
    drop(returned);
    assert_eq!(observer.view().unwrap().pending_backend_returns(), 0);
    assert_eq!(handle.entry_count(), 0);
    registry
        .shutdown_until(Instant::now() + Duration::from_secs(1))
        .await
        .unwrap();
}

#[tokio::test]
async fn unclosed_return_is_retained_once_and_does_not_block_either_registration() {
    let mut registry = LogicalExecutionRuntimeRegistry::new();
    let handle = registry.handle();
    let exact = execution(985);
    let member = node_execution(exact);
    let source = OriginalLogicalExit::new();
    let (unknown, activation, release_unknown) = install_backend_component_runtime_for_original(
        &handle,
        exact,
        vec![member],
        Some(source.clone()),
    );
    let returned = original_return(&handle, &unknown, activation, member);
    let observer =
        crate::coordination::original_exit::LogicalExecutionExitObserver::new(source.clone());
    drop(returned);
    assert_eq!(handle.active_backend_custody_count(), 0);
    assert!(source.owner_failure().is_some());
    assert_eq!(observer.view().unwrap().pending_backend_returns(), 1);
    source.report_exit(handle.recovery());
    assert_eq!(handle.recovery().count(), 1);
    release_unknown();
    let (_, _, release_healthy) =
        install_backend_component_runtime(&handle, execution(986), vec![]);
    release_healthy();
    registry
        .shutdown_until(Instant::now() + Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(handle.entry_count(), 0);
    assert_eq!(observer.view().unwrap().pending_backend_returns(), 1);
    assert_eq!(handle.recovery().count(), 1);
    handle.recovery().release_fixture();
}

#[tokio::test]
async fn shutdown_cut_refuses_late_backend_return_reservation_without_activation() {
    let mut registry = LogicalExecutionRuntimeRegistry::new();
    let handle = registry.handle();
    let exact = execution(987);
    let member = node_execution(exact);
    let source = OriginalLogicalExit::new();
    let observer =
        crate::coordination::original_exit::LogicalExecutionExitObserver::new(source.clone());
    let (registration, _, release) = install_backend_component_runtime_for_original(
        &handle,
        exact,
        vec![member],
        Some(source.clone()),
    );
    handle.begin_shutdown();
    assert!(matches!(
        handle.reserve_active_backend_owner(&registration, exact, &[member]),
        Err(LogicalExecutionRuntimeRegistryError::RegistryClosing)
    ));
    assert_eq!(handle.active_backend_custody_count(), 0);
    assert_eq!(observer.view().unwrap().pending_backend_returns(), 0);
    release();
    registry
        .shutdown_until(Instant::now() + Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(handle.entry_count(), 0);
}
