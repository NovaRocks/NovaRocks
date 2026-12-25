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

// Neutral actual Root/bank/receipt tests; installed physical cases tracked separately.
struct OriginalOpenPanic {
    dropped: Arc<AtomicU64>,
}
impl Drop for OriginalOpenPanic {
    fn drop(&mut self) {
        self.dropped.fetch_add(1, Ordering::SeqCst);
    }
}
#[derive(Debug)]
struct OriginalOpenPanicPort {
    dropped: Arc<AtomicU64>,
}
impl LogicalExecutionBackendPort for OriginalOpenPanicPort {
    fn bind_in(
        &self,
        _source: &mut Option<LogicalBackendOpenRequest>,
        _target: &mut Option<LogicalBackendSession>,
    ) -> Result<(), LogicalBackendOpenError> {
        let dropped = Arc::clone(&self.dropped);
        std::panic::panic_any(OriginalOpenPanic { dropped })
    }
}
struct OriginalExitPanicWake;
impl std::task::Wake for OriginalExitPanicWake {
    fn wake(self: Arc<Self>) {
        std::panic::panic_any(OriginalExitWakePanic);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        std::panic::panic_any(OriginalExitWakePanic);
    }
}
struct OriginalExitWakePanic;

#[tokio::test]
async fn cancelled_unpolled_start_answers_and_reports_its_exit_separately() {
    let (control, root) = governance().await;
    let mut control = {
        let retirement = root.owner.retirement_observer().unwrap();
        let executions = Arc::new(TestExecutions::default());
        let (bank, _shutdown, mut registry, client) =
            unpolled_test_driver(&control, Arc::new(BindingBackendPort));
        let mut start = StartSlots::new(
            &client,
            completion_request_in(&executions, UnreachablePreparationPort),
            root.owner,
        );
        start.accept(&client).unwrap();
        assert!(start.input.is_none() && start.owner.is_none());
        let mut observer = start.exit.take().unwrap();
        let mut wait = Box::pin(std::future::poll_fn(|cx| observer.poll_exit(cx)));
        assert!(futures::poll!(&mut wait).is_pending());
        drop(wait);
        // The current-thread runtime has not polled the accepted task yet.
        executions.stop();
        let error = start
            .ready
            .take()
            .unwrap()
            .await
            .err()
            .expect("shutdown cancels a start without a writer");
        assert_eq!(error.kind(), QueryExecutionErrorKind::Cancelled);
        let receipt = std::future::poll_fn(|cx| observer.poll_exit(cx))
            .await
            .unwrap();
        assert_eq!(
            receipt.local_disposition(),
            crate::api::LocalExecutionDisposition::ActualSourcesExited
        );
        assert_eq!(
            receipt.remote_disposition(),
            crate::api::RemoteExecutionDisposition::RemoteNotReported
        );
        assert_eq!(
            receipt.view().actor_phase(),
            crate::api::LogicalActorExitPhase::Unreserved
        );
        root.business.release();
        executions.join().await;
        drop(bank);
        registry
            .shutdown_until(Instant::now() + Duration::from_secs(1))
            .await
            .unwrap();
        drop(receipt);
        tokio::time::timeout(Duration::from_secs(2), async {
            while !retirement.is_reclaimed().unwrap() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        control
    };
    control.finish().await;
}

#[tokio::test]
async fn observed_real_open_panic_survives_cancelled_wait_and_registry_retirement() {
    let (control, root) = governance().await;
    let mut control = {
        let dropped = Arc::new(AtomicU64::new(0));
        let executions = Arc::new(TestExecutions::default());
        let (bank, _shutdown, mut registry, client) = unpolled_test_driver(
            &control,
            Arc::new(OriginalOpenPanicPort {
                dropped: Arc::clone(&dropped),
            }),
        );
        let mut start = StartSlots::new(
            &client,
            completion_request_in(&executions, UnreachablePreparationPort),
            root.owner,
        );
        start.accept(&client).unwrap();
        let mut observer = start.exit.take().unwrap();
        let mut wait = Box::pin(std::future::poll_fn(|cx| observer.poll_exit(cx)));
        assert!(futures::poll!(&mut wait).is_pending());
        drop(wait);
        executions.join().await;
        assert!(start.ready.take().unwrap().await.is_err());
        {
            let view = observer.view().unwrap();
            assert_eq!(
                view.actor_phase(),
                crate::api::LogicalActorExitPhase::Unreserved
            );
            assert!(view.backend_action_started());
            assert!(view.role_ended() && view.role_failed());
        }
        assert!(
            futures::poll!(std::future::poll_fn(|cx| observer.poll_exit(cx))).is_pending(),
            "Session return is not fabricated from no actor"
        );
        drop(observer);
        root.business.release();
        drop(bank);
        registry
            .shutdown_until(Instant::now() + Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(
            dropped.load(Ordering::SeqCst),
            0,
            "query receiver still retains original payload"
        );
        assert_eq!(registry.recovery().count(), 1);
        registry.recovery().release_fixture();
        assert_eq!(
            dropped.load(Ordering::SeqCst),
            1,
            "only explicit fixture disposal destroys the actual payload"
        );
        control
    };
    control.finish().await;
}

#[cfg(unix)]
fn supervisor_probe_child(test: &str, expected: &str) -> bool {
    use std::os::unix::process::ExitStatusExt;
    const CHILD: &str = "NOVAROCKS_LOGICAL_ROOT_PROBE";
    if std::env::var(CHILD).as_deref() == Ok(test) {
        return true;
    }
    let run = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            &format!("{}::{test}", module_path!().split_once("::").unwrap().1),
            "--nocapture",
        ])
        .env(CHILD, test)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&run.stderr);
    assert_eq!(run.status.signal(), Some(6), "{stderr}");
    assert!(
        stderr.contains("category=shared_corruption component=logical_execution_supervisor"),
        "{stderr}"
    );
    assert!(stderr.contains(expected), "{stderr}");
    false
}

#[cfg(unix)]
#[tokio::test]
async fn original_supervisor_poll_panic_stops_the_process() {
    if !supervisor_probe_child(
        "original_supervisor_poll_panic_stops_the_process",
        "supervisor poll",
    ) {
        return;
    }
    let control = governance_empty();
    let (bank, shutdown, registry, client) =
        unpolled_test_driver(&control, Arc::new(PanickingOpenBackendPort));
    let mut work = MountedBackground::start(&control, &client, WorkClass::Query).await;
    work.signals.release.store(true, Ordering::Release);
    let wake = std::task::Waker::from(Arc::new(OriginalExitPanicWake));
    assert!(
        work.exit
            .poll_exit(&mut std::task::Context::from_waker(&wake))
            .is_pending()
    );
    run_supervisor_owned(
        registry.handle(),
        bank,
        NonZeroUsize::new(7).unwrap(),
        shutdown.subscribe(),
        OriginalRootPanic::empty(),
        crate::session_control::StatementProgressSlot::empty(),
    )
    .await;
    panic!("a panic beyond the original role must stop the process");
}

#[tokio::test(flavor = "current_thread")]
async fn confirmed_shutdown_cancellation_retains_background_work_without_escalation() {
    for after_poll in [false, true] {
        let control = governance_empty();
        let (mut supervisor, client) = test_supervisor(
            &control,
            Handle::current(),
            Arc::new(BindingBackendPort),
            QueryProcessNamespace::new(0x8e),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            supervisor_config(),
        );
        // No await between spawning this original root and aborting it in the
        // first branch: current_thread proves its body has never been polled.
        let mut first = MountedBackground::start(&control, &client, WorkClass::Query).await;
        let second = control.begin_root().await;
        let dropped = Arc::clone(&first.signals);
        if after_poll {
            let receipt = first.ready.take().unwrap().await.unwrap();
            receipt.finish();
        }
        supervisor.shutdown.send_replace(true);
        supervisor.join.as_ref().unwrap().abort();
        let joined =
            tokio::time::timeout(Duration::from_secs(2), supervisor.join.as_mut().unwrap())
                .await
                .expect("same original root JoinHandle must actually exit");
        let raw = match joined {
            Err(raw) => raw,
            Ok(_) => panic!("the actual root was aborted before normal completion"),
        };
        let was_cancelled = raw.is_cancelled();
        let outcome = supervisor.receive_original_root_join_failure(raw);
        supervisor.run_outcome = Some(outcome);
        supervisor.join.take();
        let shutdown_started = *supervisor.shutdown.borrow();

        let mut start = StartSlots::new(
            &client,
            completion_request(UnreachablePreparationPort),
            second.owner,
        );
        let refused = start.accept(&client).is_err();
        let sources_preserved = start.input.is_some()
            && start.owner.is_some()
            && start.ready.is_none()
            && start.exit.is_none();
        let original_input_retained = dropped.residual_dropped.load(Ordering::SeqCst) == 0;
        let not_released = first.scope.check().is_ok();
        let cancelled_bank_retained = supervisor
            .original_root_panic()
            .is_some_and(|view| view.was_cancelled() && view.primary().is_none());
        let exact_join_retained = supervisor
            .original_root_join_failure()
            .is_some_and(tokio::task::JoinError::is_cancelled);
        let same_raw_join = Arc::ptr_eq(
            supervisor.original_root_failure.as_ref().unwrap(),
            supervisor
                .original_root_panic
                .as_ref()
                .unwrap()
                .shared
                .join_failure
                .get()
                .unwrap(),
        );

        // These are abnormal-root facts, not normal shutdown success. Dispose
        // through the original process-exit author before asserting them.
        drop(start.input.take());
        start
            .owner
            .take()
            .unwrap()
            .complete_after_terminal_cancel_settled();
        second.business.release();
        supervisor.abandon_for_process_exit();
        let MountedBackground { ready, exit, .. } = first;
        drop((ready, exit, client));
        let after_disposition = dropped.residual_dropped.load(Ordering::SeqCst);
        let mut control = control;
        // Explicit process-exit disposal destroys the unpolled original owner
        // as Orphaned; it does not author normal completion or WC Drained.
        control.finish_for_process_exit().await;
        assert!(was_cancelled && exact_join_retained && same_raw_join);
        assert!(
            shutdown_started,
            "the original supervisor initiated shutdown before cancellation"
        );
        assert!(
            refused && sources_preserved,
            "a retained but service-less original ingress must refuse without consuming sources"
        );
        assert!(original_input_retained && not_released && cancelled_bank_retained);
        assert_eq!(
            after_disposition, 1,
            "only explicit original process disposition destroyed the accepted source"
        );
    }
}

#[tokio::test]
async fn cancelled_placement_ends_the_execution_and_the_job_releases_its_port() {
    let (control, root) = governance().await;
    let mut control = {
        let scope = root.owner.scope();
        let retirement = root.owner.retirement_observer().unwrap();
        let requester = root.owner.cancellation_requester();
        let entered = Arc::new(tokio::sync::Notify::new());
        let drops = Arc::new(AtomicU64::new(0));
        let (mut supervisor, client) = test_supervisor(
            &control,
            Handle::current(),
            Arc::new(BindingBackendPort),
            QueryProcessNamespace::new(0x8f),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            supervisor_config(),
        );
        let mut start = StartSlots::new(
            &client,
            completion_request(HeldPreparation {
                _original: DropTrackedPreparationPort {
                    drops: Arc::clone(&drops),
                },
                entered: Arc::clone(&entered),
            }),
            root.owner,
        );
        start.accept(&client).unwrap();
        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("the placement job is running");
        let mut observer = start.exit.take().unwrap();
        assert!(futures::poll!(std::future::poll_fn(|cx| observer.poll_exit(cx))).is_pending());
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        requester.request(CancellationReason::Requested).unwrap();
        assert!(start.ready.take().unwrap().await.is_err());
        let receipt = tokio::time::timeout(
            Duration::from_secs(2),
            std::future::poll_fn(|cx| observer.poll_exit(cx)),
        )
        .await
        .expect("original role clear and explicit backend body Drop must complete")
        .unwrap();
        let view = receipt.view();
        assert!(view.backend_preparation_exited());
        assert_eq!(
            view.actor_phase(),
            crate::api::LogicalActorExitPhase::Unreserved
        );
        assert!(view.backend_preparation_failure().is_none());
        drop(view);
        assert_eq!(
            receipt.local_disposition(),
            crate::api::LocalExecutionDisposition::ActualSourcesExited
        );
        assert_eq!(
            receipt.remote_disposition(),
            crate::api::RemoteExecutionDisposition::RemoteNotReported
        );
        // Nobody waits for the interrupted job. It releases the port itself.
        tokio::time::timeout(Duration::from_secs(2), async {
            while drops.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the returned job dropped its original port");
        assert!(
            !retirement.is_reclaimed().unwrap(),
            "original receipt footer is still live"
        );
        root.business.release();
        supervisor
            .shutdown_until(Instant::now() + Duration::from_secs(2))
            .await
            .unwrap();
        drop(receipt);
        drop(observer);
        tokio::time::timeout(Duration::from_secs(2), scope.wait_released())
            .await
            .unwrap();
        control
    };
    control.finish().await;
}

#[cfg(unix)]
#[tokio::test]
async fn original_supervisor_destruction_panic_stops_the_process() {
    if !supervisor_probe_child(
        "original_supervisor_destruction_panic_stops_the_process",
        "supervisor destruction panicked",
    ) {
        return;
    }
    struct StatementStopCause;
    struct StopWake<T: Send + Sync + 'static> {
        payload: std::sync::Mutex<Option<T>>,
    }
    impl<T: Send + Sync + 'static> std::task::Wake for StopWake<T> {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            let payload = self.payload.lock().unwrap().take();
            if let Some(payload) = payload {
                std::panic::panic_any(payload);
            }
        }
    }
    let control = governance_empty();
    {
        let (bank, shutdown, registry, _client) =
            unpolled_test_driver(&control, Arc::new(PanickingOpenBackendPort));
        let statements = crate::session_control::StatementProgressSlot::empty();
        statements
            .install(crate::query_control::QueryApplicationControl::service())
            .unwrap();
        let statement_waker = std::task::Waker::from(Arc::new(StopWake {
            payload: std::sync::Mutex::new(Some(StatementStopCause)),
        }));
        let mut cursor = crate::session_control::StatementProgressCursor::default();
        let budget = NonZeroUsize::new(7).unwrap();
        // Prime the real finite scanner using an inert waker. Register the
        // throwing waker only once idle, so it still fails at the actual
        // stop notification rather than an ordinary bounded scan yield.
        let idle_waker = futures::task::noop_waker();
        let mut idle_cx = std::task::Context::from_waker(&idle_waker);
        let mut idle = false;
        for _ in 0..2 {
            if statements
                .poll_turn(&mut cursor, budget, &mut idle_cx)
                .is_pending()
            {
                idle = true;
                break;
            }
        }
        assert!(idle, "the actual finite scanner must reach idle");
        assert!(
            statements
                .poll_turn(
                    &mut cursor,
                    budget,
                    &mut std::task::Context::from_waker(&statement_waker)
                )
                .is_pending()
        );
        let retirement = OriginalRootPanic::empty();
        // Tokio spawn never synchronously polls; current-thread abort occurs
        // before yielding, while the real pre-poll guard already exists.
        #[expect(
            clippy::disallowed_methods,
            reason = "This fixture retains the supervisor service JoinHandle and observes its actual shutdown or join failure."
        )]
        let join = Handle::current().spawn(run_supervisor_owned(
            registry.handle(),
            bank,
            budget,
            shutdown.subscribe(),
            retirement.clone(),
            Arc::clone(&statements),
        ));
        shutdown.send_replace(true);
        join.abort();
        let _ = join.await;
        panic!("supervisor cleanup panic must stop the process");
    }
}
