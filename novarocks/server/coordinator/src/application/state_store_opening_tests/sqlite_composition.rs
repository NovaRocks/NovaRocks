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

//! Actual SQLite composition through the production FA original receivers.
//! Drive an MV projection write and read through the same original SQLite owner.

use super::*;
use crate::query_execution::maintenance::io_admission::MetadataIoAdmission;
use novarocks_mv::{
    persistence::test_support::KeyedProjectionFixture, product::MvTarget,
    state_store_repository::StateStoreMvRepository,
};
use novarocks_resource_contract::SharedDependency;
use novarocks_state_store::StateStoreProviderFactory;
use novarocks_state_store_runtime::{
    StateStoreHostInput, StateStoreProviderRegistration, StateStoreProviderRegistry,
};
use novarocks_state_store_sqlite::{
    SQLITE_STATE_STORE_PROVIDER_ID, SqliteStateStoreProviderFactory,
};
use novarocks_workload_control::{
    ControlStorageConfig, ResultCapacityConfig, RootWork, WorkClass, WorkOwner, WorkRequest,
    WorkloadConfig, WorkloadControl,
    joint_admission::{JointProgress, JointProgressDriver, ResponsibilityConfig},
};
use std::{future::Future, num::NonZeroUsize, path::Path, task::Poll};

fn prepare_sqlite(path: &Path) -> CoordinatorStateStoreOpening {
    // Register the actual selected provider. No persistent-memory substitute
    // and no legacy open() can satisfy this prepared/original receiver.
    let path = path.to_owned();
    let descriptor = SqliteStateStoreProviderFactory::new(path.clone())
        .descriptor()
        .to_owned();
    let mut registry = StateStoreProviderRegistry::new();
    registry
        .register(StateStoreProviderRegistration::new(descriptor, move |_| {
            Ok(Box::new(SqliteStateStoreProviderFactory::new(path.clone())))
        }))
        .unwrap();
    let prepared = StateStoreHost::prepare_original_open(
        &registry,
        StateStoreHostInput {
            cluster_id: "actual-sqlite-original-composition".into(),
            provider_id: SQLITE_STATE_STORE_PROVIDER_ID,
            limits: novarocks_state_store_sqlite::SQLITE_STATE_STORE_CAPACITY.limits(),
            run_policy: StateStoreRunPolicy::default(),
        },
        Instant::now() + Duration::from_secs(5),
    )
    .unwrap();
    assert_eq!(
        prepared.original_blocking_dependency_facts(),
        &[SharedDependency::LocalHost]
    );
    CoordinatorStateStoreOpening::new(prepared)
}

async fn open_sqlite(
    opening: &mut CoordinatorStateStoreOpening,
    ready: &mut Option<StateStoreHost>,
) {
    opening.start().unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        std::future::poll_fn(|cx| opening.poll_open(cx, ready)),
    )
    .await
    .expect("actual SQLite Open phase and QA footer")
    .unwrap();
    assert_eq!(
        ready.as_ref().unwrap().original_blocking_dependency_facts(),
        Some([SharedDependency::LocalHost].as_slice())
    );
}

fn original_control() -> (WorkloadControl, JointProgressDriver) {
    let control = WorkloadControl::try_new_counted(WorkloadConfig {
        root_limit: 4,
        business_limit: 4,
        scope_records_limit: 4,
        ..WorkloadConfig::default()
    })
    .unwrap()
    .owner;
    let (_, driver) = control
        .configure_responsibility(ResponsibilityConfig {
            work_per_turn: NonZeroUsize::new(1).unwrap(),
        })
        .unwrap();
    control
        .configure_control_storage(ControlStorageConfig::new(4, &[]))
        .unwrap();
    control
        .configure_result_capacity(ResultCapacityConfig::V1)
        .unwrap();
    control.mark_ready().unwrap();
    (control, driver)
}

fn original_root() -> (WorkloadControl, JointProgressDriver, RootWork) {
    let (control, driver) = original_control();
    let root = control
        .try_begin_root(WorkRequest::new(WorkClass::Management))
        .unwrap();
    (control, driver, root)
}

fn drive_one(driver: &mut JointProgressDriver, cx: &Context<'_>) {
    if matches!(driver.step(), JointProgress::More) {
        cx.waker().wake_by_ref();
    }
}

// Borrow the real production inventory and driver; this helper implements no
// provider phase, receiving, retry, publication, or physical-exit algorithm.
async fn with_original_progress<F: Future>(
    original: &StateStoreOriginalOwner,
    io: &Arc<MetadataIoAdmission>,
    root: &WorkOwner,
    driver: &mut JointProgressDriver,
    future: F,
) -> F::Output {
    tokio::pin!(future);
    tokio::time::timeout(
        Duration::from_secs(5),
        std::future::poll_fn(|cx| {
            original.poll_progress(cx).unwrap();
            io.poll_progress(root, cx).unwrap();
            let result = future.as_mut().poll(cx);
            drive_one(driver, cx);
            result
        }),
    )
    .await
    .expect("same Root and provider state store made progress")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_sqlite_original_mv_projection_and_pinned_host_close_share_production_receivers() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("actual-original.sqlite");
    // Stable receiving precedes the first borrowed Open poll.
    let mut opening = prepare_sqlite(&path);
    let mut ready = None;
    open_sqlite(&mut opening, &mut ready).await;
    let host = ready.as_ref().unwrap();
    let (vocabulary, instance) = host.original_blocking_sources().unwrap();
    let dependencies = host.original_blocking_dependency_facts().unwrap().to_vec();
    let store = host.state_store().unwrap();
    let policy = host.run_policy();
    let (_control, mut driver, root) = original_root();
    let io = MetadataIoAdmission::for_original_source(&root.owner, dependencies).unwrap();
    let mut original = StateStoreOriginalOwner::for_root(
        &opening.executor(),
        vocabulary,
        instance,
        root.owner.scope(),
        policy,
    )
    .unwrap();
    let context = original.context(Instant::now() + Duration::from_secs(5));
    with_original_progress(
        &original,
        &io,
        &root.owner,
        &mut driver,
        std::future::poll_fn(|cx| {
            if io.poll_progress(&root.owner, cx).unwrap() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }),
    )
    .await;
    let repository = StateStoreMvRepository::open(store.clone(), policy)
        .await
        .unwrap();
    let target = MvTarget::from_parts(Some("ice"), "sales", "orders_mv");
    let projection = KeyedProjectionFixture::new(target.clone(), Some(9))
        .build_view_backed()
        .unwrap();
    let original_repository = repository.in_execution(&context);
    let written = with_original_progress(
        &original,
        &io,
        &root.owner,
        &mut driver,
        original_repository.install_keyed_projection(uuid::Uuid::now_v7(), projection, None),
    )
    .await
    .unwrap();
    let observed = with_original_progress(
        &original,
        &io,
        &root.owner,
        &mut driver,
        original_repository.find_keyed_by_target(&target),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(observed.projection.mv_id, written.projection.mv_id);
    // Business completion does not retire serial transaction/evidence phases.
    tokio::time::timeout(
        Duration::from_secs(5),
        std::future::poll_fn(|cx| {
            io.poll_progress(&root.owner, cx).unwrap();
            let result = original.poll_closed(cx);
            drive_one(&mut driver, cx);
            result
        }),
    )
    .await
    .expect("both actual transaction/evidence tails exited")
    .unwrap();
    assert!(original.local_health_failure().is_none());
    drop(context);
    drop(original);
    tokio::time::timeout(
        Duration::from_secs(5),
        std::future::poll_fn(|cx| {
            let result = io.poll_quiescent(&root.owner, cx);
            drive_one(&mut driver, cx);
            result
        }),
    )
    .await
    .expect("same Root metadata source actually quiesced")
    .unwrap();
    drop(io);
    root.owner.complete();
    root.business.release();
    // Run the host's actual sweep on the selected SQLite evidence owner.
    let (abandoned, witness) = store.attempts().reserve().unwrap();
    abandoned.mark_dispatched().unwrap();
    drop(abandoned);
    drop(witness);
    assert_eq!(store.attempts().abandoned(), 1);
    let sweep = crate::state_store::AbandonedAttemptSweeper::new(
        store.clone(),
        opening.evidence_progress(ready.as_ref().unwrap()).unwrap(),
        policy,
    );
    let released = tokio::time::timeout(Duration::from_secs(5), sweep.sweep_once())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(released, 1);
    assert_eq!(store.attempts().abandoned(), 0);
    drop(sweep);

    // This real instance-issued observation pins the real evidence connection
    // and file lifetime. It has never been dispatched, so cancellation is exact.
    let (attempt, pin) = store.attempts().reserve().unwrap();
    assert_eq!(attempt.id().scope(), instance);
    attempt.cancel_before_dispatch().unwrap();
    drop(attempt);
    drop(repository);
    drop(store);
    let deadline = Instant::now() + Duration::from_secs(5);
    let held = tokio::time::timeout(
        Duration::from_millis(100),
        std::future::poll_fn(|cx| opening.poll_close(&mut ready, deadline, cx)),
    )
    .await;
    assert!(
        held.is_err(),
        "an actual Observation still pins SQLite close"
    );
    assert!(
        ready.is_some(),
        "timeout cannot clear the actual Host receiver"
    );
    assert!(opening.instance_close.as_ref().unwrap().original.is_some());
    assert_eq!(
        ready.as_ref().unwrap().lifecycle(),
        novarocks_state_store_runtime::StateStoreHostLifecycle::Draining
    );
    // Release only AFTER the resumed borrower is already Pending. The
    // observer cannot poll Source or notify its waker; no hand-authored receipt
    // or manual repoll can substitute for the owner's policy timer.
    let (release_tx, release_rx) = mpsc::channel();
    let observer = std::thread::spawn(move || {
        let waiting = release_rx.recv_timeout(Duration::from_secs(1)).is_ok();
        std::thread::sleep(Duration::from_millis(50));
        drop(pin);
        waiting
    });
    let mut release_tx = Some(release_tx);
    let closed = tokio::time::timeout(
        Duration::from_secs(5),
        std::future::poll_fn(|cx| {
            let result = opening.poll_close(&mut ready, deadline, cx);
            if result.is_pending()
                && let Some(notice) = release_tx.take()
            {
                notice.send(()).unwrap();
            }
            result
        }),
    )
    .await;
    let released_after_pending = observer.join().unwrap();
    assert!(
        released_after_pending,
        "pin release followed a real Pending poll"
    );
    closed
        .expect("original owner backoff completed Store/Evidence/File close")
        .unwrap();
    assert!(
        ready.is_none(),
        "receiver and QA footers precede Host removal"
    );
    assert!(opening.original_failure().is_none());
    opening.shutdown_executor_until(deadline).await.unwrap();
    assert_eq!(opening.executor_observation().snapshot().threads, 0);
    // Same-path actual OriginalOpen proves the process-exclusive file lease
    // was released. A legacy open or a new in-memory store cannot prove this.
    let mut reopened = prepare_sqlite(&path);
    open_sqlite(&mut reopened, &mut ready).await;
    let (_, new_instance) = ready.as_ref().unwrap().original_blocking_sources().unwrap();
    assert_ne!(new_instance, instance);
    let reopened_deadline = Instant::now() + Duration::from_secs(5);
    tokio::time::timeout(
        Duration::from_secs(5),
        std::future::poll_fn(|cx| reopened.poll_close(&mut ready, reopened_deadline, cx)),
    )
    .await
    .expect("reopened actual instance closed")
    .unwrap();
    assert!(ready.is_none());
    reopened
        .shutdown_executor_until(reopened_deadline)
        .await
        .unwrap();
    assert_eq!(reopened.executor_observation().snapshot().threads, 0);
}

async fn close_sqlite(
    opening: &mut CoordinatorStateStoreOpening,
    ready: &mut Option<StateStoreHost>,
) {
    let deadline = Instant::now() + Duration::from_secs(5);
    tokio::time::timeout(
        Duration::from_secs(5),
        std::future::poll_fn(|cx| opening.poll_close(ready, deadline, cx)),
    )
    .await
    .expect("real SQLite evidence connection and file holder closed")
    .unwrap();
    assert!(ready.is_none());
    assert!(opening.original_failure().is_none());
    opening.shutdown_executor_until(deadline).await.unwrap();
    assert_eq!(opening.executor_observation().snapshot().threads, 0);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_actual_catalog_bootstrap_borrow_still_closes_sqlite_before_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("catalog-bootstrap-abandoned.sqlite");
    let mut opening = prepare_sqlite(&path);
    let mut ready = None;
    open_sqlite(&mut opening, &mut ready).await;
    let request = opening
        .bootstrap_read_execution(ready.as_ref().unwrap())
        .unwrap();
    let context =
        novarocks_state_store::StateStoreReadExecution::read_transaction_context(&request).unwrap();
    let mut read = Box::pin(novarocks_catalog::CatalogAttachmentRepository::open_in(
        ready.as_ref().unwrap().state_store().unwrap(),
        ready.as_ref().unwrap().run_policy(),
        &context,
    ));
    let pending = std::future::poll_fn(|cx| Poll::Ready(read.as_mut().poll(cx).is_pending())).await;
    assert!(
        pending,
        "the borrowed read registered an actual original phase before any owner dispatch"
    );
    // Do not hand-poll a fictitious completion or release a provider resource.
    // The original Host retains this bound Source after both borrowers leave.
    drop(read);
    drop(context);
    close_sqlite(&mut opening, &mut ready).await;
    let mut reopened = prepare_sqlite(&path);
    open_sqlite(&mut reopened, &mut ready).await;
    close_sqlite(&mut reopened, &mut ready).await;
}

#[cfg(novarocks_dev_controls)]
#[tokio::test]
async fn sqlite_open_spawn_refusal_keeps_original_error_and_allows_shutdown() {
    use novarocks_failure_types::FailureProjection;

    let directory = tempfile::tempdir().unwrap();
    let mut opening = prepare_sqlite(&directory.path().join("fail-open.sqlite"));
    opening
        .executor()
        .fail_next_thread_spawn_for_test(std::io::ErrorKind::WouldBlock.into());
    opening.start().unwrap();
    let mut ready = None;
    let result = std::future::poll_fn(|cx| opening.poll_open(cx, &mut ready))
        .await
        .unwrap_err();
    let failure = result.original_state_store_failure().unwrap();
    assert_eq!(
        failure.failure_fact(),
        novarocks_query::execution_error::QueryFailureReason::ExecutorThreadSpawnFailed
            .failure_fact()
    );
    assert!(
        failure
            .downcast_ref::<novarocks_query::cpu::WorkerClaimError>()
            .is_some()
    );
    assert!(ready.is_none());
    assert_eq!(opening.executor_observation().snapshot().spawn_failures, 1);
    let deadline = Instant::now() + Duration::from_secs(5);
    std::future::poll_fn(|cx| opening.poll_close(&mut ready, deadline, cx))
        .await
        .unwrap();
    opening.shutdown_executor_until(deadline).await.unwrap();
    assert_eq!(opening.executor_observation().snapshot().threads, 0);
    assert_eq!(opening.original_failure(), Some(failure));
}

#[tokio::test]
async fn sqlite_host_joins_its_own_workers_while_other_executors_keep_serving() {
    use crate::task_execution::blocking_io::ConnectorBlockingIoSupervisor;
    use novarocks_query::cpu::DispatchExecutorOwner;

    let directory = tempfile::tempdir().unwrap();
    let mut opening = prepare_sqlite(&directory.path().join("independent-close.sqlite"));
    let mut ready = None;
    open_sqlite(&mut opening, &mut ready).await;
    assert!(opening.executor_observation().snapshot().threads > 0);

    let mut dispatch_owner = DispatchExecutorOwner::new();
    let dispatch = dispatch_owner.executor();
    let mut connector = ConnectorBlockingIoSupervisor::new(tokio::runtime::Handle::current());
    let connector_submitter = connector.executor_for_test().clone();
    let others = [dispatch.submitter(), &connector_submitter];
    let gates = [Gate::new(), Gate::new()];
    let _rescue = [Rescue(gates[0].clone()), Rescue(gates[1].clone())];
    let mut held = Vec::new();
    for (&submitter, gate) in others.iter().zip(&gates) {
        let worker_gate = gate.clone();
        held.push(
            submitter
                .start_job(move || worker_gate.wait())
                .expect("start another owner's original job"),
        );
        gate.reached().await;
    }
    close_sqlite(&mut opening, &mut ready).await;
    assert_eq!(dispatch_owner.observation().snapshot().running_jobs, 1);
    assert_eq!(connector.observation().snapshot().running_jobs, 1);
    for (submitter, prefix) in others
        .into_iter()
        .zip(["dispatcher-query-", "connector-io-"])
    {
        let mut receipt = submitter
            .start_job(|| std::thread::current().name().unwrap().to_owned())
            .unwrap();
        let name = tokio::time::timeout(
            Duration::from_secs(3),
            std::future::poll_fn(|cx| receipt.poll_result(cx)),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(name.starts_with(prefix), "{name}");
        std::future::poll_fn(|cx| receipt.poll_actual_exit(cx))
            .await
            .unwrap();
    }
    for (gate, mut receipt) in gates.into_iter().zip(held) {
        gate.release();
        std::future::poll_fn(|cx| receipt.poll_result(cx))
            .await
            .unwrap();
        std::future::poll_fn(|cx| receipt.poll_actual_exit(cx))
            .await
            .unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    connector.shutdown_until(deadline).await.unwrap();
    dispatch_owner.shutdown_until(deadline).await.unwrap();
}
