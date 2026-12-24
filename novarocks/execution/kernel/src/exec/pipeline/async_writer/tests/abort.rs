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

//! Aborting: one abort per writer, and what its failure may change.

use super::*;

#[test]
fn append_failure_aborts_once_and_releases_queue_memory() {
    let calls = Arc::new(Calls::default());
    let config = AsyncWriterQueueConfig {
        max_batches: 1,
        max_rows: 4,
        max_bytes: 1024,
        abort_timeout: Duration::from_secs(1),
    };
    let (owner, error, tracker, _runtime) = owner(Arc::clone(&calls), None, true, false, config);
    let input = batch(2);
    let bytes = crate::exec::chunk::record_batch_bytes(&input);
    owner.enqueue(input, bytes).expect("enqueue failing append");
    wait_until(|| owner.is_done());
    assert_eq!(calls.aborted.load(Ordering::Relaxed), 1);
    assert_eq!(calls.finished.load(Ordering::Relaxed), 0);
    assert_eq!(owner.queued_usage(), (0, 0));
    assert_eq!(tracker.current(), 0);
    assert!(
        error
            .error()
            .expect("runtime error")
            .detail()
            .contains("injected append failure")
    );
}

#[test]
fn cancellation_retains_inflight_append_then_cooperatively_aborts() {
    let calls = Arc::new(Calls::default());
    let gate = Arc::new(Notify::new());
    let config = AsyncWriterQueueConfig {
        max_batches: 1,
        max_rows: 4,
        max_bytes: 1024,
        abort_timeout: Duration::from_secs(1),
    };
    let (mut owner, error, tracker, _runtime) = owner(
        Arc::clone(&calls),
        Some(Arc::clone(&gate)),
        false,
        false,
        config,
    );
    let input = batch(2);
    let bytes = crate::exec::chunk::record_batch_bytes(&input);
    owner.enqueue(input, bytes).expect("enqueue slow append");
    wait_until(|| calls.append_started.load(Ordering::Relaxed) == 1);
    owner.request_abort();
    assert!(!owner.is_done());
    assert!(!owner.actor_exited());
    assert_eq!(owner.queued_usage(), (2, bytes));
    assert_eq!(tracker.allocated(), 0);
    assert_eq!(calls.aborted.load(Ordering::Relaxed), 0);
    gate.notify_one();
    wait_until(|| owner.actor_exited());
    assert_eq!(calls.aborted.load(Ordering::Relaxed), 1);
    assert_eq!(calls.appended.load(Ordering::Relaxed), 2);
    assert_eq!(calls.finished.load(Ordering::Relaxed), 0);
    assert_eq!(tracker.current(), 0);
    assert!(error.error().is_none());
}

#[test]
fn cancellation_drops_cancel_safe_open_without_an_unreachable_writer_abort() {
    struct OpenDropGuard(Arc<AtomicUsize>);

    impl Drop for OpenDropGuard {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    struct CancelSafeOpenExecution {
        catalog_handle: CatalogHandle,
        started: Arc<AtomicUsize>,
        effects: Arc<AtomicUsize>,
        dropped: Arc<AtomicUsize>,
        gate: Arc<Notify>,
    }

    #[async_trait::async_trait]
    impl ConnectorWriteExecution for CancelSafeOpenExecution {
        fn catalog_handle(&self) -> &CatalogHandle {
            &self.catalog_handle
        }

        async fn open_writer(
            &self,
            _request: ConnectorOpenWriterRequest,
        ) -> Result<Box<dyn ConnectorBatchWriter>, ConnectorError> {
            let _drop_guard = OpenDropGuard(Arc::clone(&self.dropped));
            self.started.fetch_add(1, Ordering::Relaxed);
            self.gate.notified().await;
            // The fixture deliberately models the SPI rule: effects may
            // begin only after open has completed and returned a writer.
            self.effects.fetch_add(1, Ordering::Relaxed);
            Ok(Box::new(ControlledWriter {
                calls: Arc::new(Calls::default()),
                append_gate: None,
                fail_append: false,
                fail_abort: false,
            }))
        }
    }

    let started = Arc::new(AtomicUsize::new(0));
    let effects = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicUsize::new(0));
    let execution = Arc::new(CancelSafeOpenExecution {
        catalog_handle: catalog_handle(),
        started: Arc::clone(&started),
        effects: Arc::clone(&effects),
        dropped: Arc::clone(&dropped),
        gate: Arc::new(Notify::new()),
    });
    let runtime = runtime();
    let error = Arc::new(RuntimeErrorState::default());
    let mut owner = AsyncWriterOwner::new(
        execution,
        request(),
        AsyncWriterQueueConfig::default(),
        Box::new(|rows, _| Ok(rows)),
    );
    owner
        .bind(
            runtime.services().sink_io().clone(),
            Arc::clone(&error),
            None,
        )
        .expect("bind async writer");
    wait_until(|| started.load(Ordering::Relaxed) == 1);

    owner.request_abort();
    wait_until(|| owner.is_done());

    assert_eq!(dropped.load(Ordering::Relaxed), 1);
    assert_eq!(effects.load(Ordering::Relaxed), 0);
    assert!(error.error().is_none());
}

#[test]
fn append_panic_aborts_exactly_once_and_is_not_a_clean_empty_finish() {
    struct PanickingExecution(CatalogHandle, Arc<Calls>);

    #[async_trait::async_trait]
    impl ConnectorWriteExecution for PanickingExecution {
        fn catalog_handle(&self) -> &CatalogHandle {
            &self.0
        }

        async fn open_writer(
            &self,
            _request: ConnectorOpenWriterRequest,
        ) -> Result<Box<dyn ConnectorBatchWriter>, ConnectorError> {
            Ok(Box::new(PanickingWriter(Arc::clone(&self.1))))
        }
    }

    struct PanickingWriter(Arc<Calls>);

    #[async_trait::async_trait]
    impl ConnectorBatchWriter for PanickingWriter {
        async fn append(&mut self, _batch: RecordBatch) -> Result<(), ConnectorError> {
            panic!("injected connector panic")
        }

        async fn finish(&mut self) -> Result<Vec<ConnectorCommitFragment>, ConnectorError> {
            Ok(Vec::new())
        }

        async fn abort(&mut self) -> Result<(), ConnectorError> {
            self.0.aborted.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    let runtime = runtime();
    let error = Arc::new(RuntimeErrorState::default());
    let tracker = LayoutProbe::new("panicking-writer-test");
    let calls = Arc::new(Calls::default());
    let mut owner = AsyncWriterOwner::new(
        Arc::new(PanickingExecution(catalog_handle(), Arc::clone(&calls))),
        request(),
        AsyncWriterQueueConfig::default(),
        Box::new(|rows, _| Ok(rows)),
    );
    owner
        .bind(
            runtime.services().sink_io().clone(),
            Arc::clone(&error),
            None,
        )
        .expect("bind async writer");
    let input = batch(2);
    let bytes = crate::exec::chunk::record_batch_bytes(&input);
    owner.enqueue(input, bytes).expect("enqueue panic batch");

    wait_until(|| owner.is_done());
    assert!(!owner.has_output());
    assert_eq!(calls.aborted.load(Ordering::Relaxed), 1);
    assert_eq!(owner.queued_usage(), (0, 0));
    assert_eq!(tracker.current(), 0);
    assert!(
        error
            .error()
            .expect("actor panic must be recorded")
            .detail()
            .contains("append connector writer batch panicked: injected connector panic")
    );
}

#[test]
fn finish_panic_cooperatively_aborts_exactly_once_and_fails() {
    struct PanickingFinishExecution {
        catalog_handle: CatalogHandle,
        calls: Arc<Calls>,
    }

    #[async_trait::async_trait]
    impl ConnectorWriteExecution for PanickingFinishExecution {
        fn catalog_handle(&self) -> &CatalogHandle {
            &self.catalog_handle
        }

        async fn open_writer(
            &self,
            _request: ConnectorOpenWriterRequest,
        ) -> Result<Box<dyn ConnectorBatchWriter>, ConnectorError> {
            Ok(Box::new(PanickingFinishWriter(Arc::clone(&self.calls))))
        }
    }

    struct PanickingFinishWriter(Arc<Calls>);

    #[async_trait::async_trait]
    impl ConnectorBatchWriter for PanickingFinishWriter {
        async fn append(&mut self, _batch: RecordBatch) -> Result<(), ConnectorError> {
            Ok(())
        }

        async fn finish(&mut self) -> Result<Vec<ConnectorCommitFragment>, ConnectorError> {
            panic!("injected finish panic")
        }

        async fn abort(&mut self) -> Result<(), ConnectorError> {
            self.0.aborted.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    let runtime = runtime();
    let error = Arc::new(RuntimeErrorState::default());
    let calls = Arc::new(Calls::default());
    let mut owner = AsyncWriterOwner::new(
        Arc::new(PanickingFinishExecution {
            catalog_handle: catalog_handle(),
            calls: Arc::clone(&calls),
        }),
        request(),
        AsyncWriterQueueConfig::default(),
        Box::new(|rows, _| Ok(rows)),
    );
    owner
        .bind(
            runtime.services().sink_io().clone(),
            Arc::clone(&error),
            None,
        )
        .expect("bind async writer");
    owner.request_finish().expect("request finish");

    wait_until(|| owner.is_done());
    assert!(!owner.has_output());
    assert_eq!(calls.aborted.load(Ordering::Relaxed), 1);
    assert!(
        error
            .error()
            .expect("finish panic must be recorded")
            .detail()
            .contains("finish connector writer panicked: injected finish panic")
    );
}

#[test]
fn abort_panic_is_cleanup_after_actual_future_drop_and_abort_exit() {
    struct PanickingAbortExecution {
        catalog_handle: CatalogHandle,
        opened: Arc<AtomicBool>,
    }

    #[async_trait::async_trait]
    impl ConnectorWriteExecution for PanickingAbortExecution {
        fn catalog_handle(&self) -> &CatalogHandle {
            &self.catalog_handle
        }

        async fn open_writer(
            &self,
            _request: ConnectorOpenWriterRequest,
        ) -> Result<Box<dyn ConnectorBatchWriter>, ConnectorError> {
            self.opened.store(true, Ordering::Release);
            Ok(Box::new(PanickingAbortWriter))
        }
    }

    struct PanickingAbortWriter;

    #[async_trait::async_trait]
    impl ConnectorBatchWriter for PanickingAbortWriter {
        async fn append(&mut self, _batch: RecordBatch) -> Result<(), ConnectorError> {
            Ok(())
        }

        async fn finish(&mut self) -> Result<Vec<ConnectorCommitFragment>, ConnectorError> {
            Ok(Vec::new())
        }

        async fn abort(&mut self) -> Result<(), ConnectorError> {
            panic!("injected abort panic")
        }
    }

    let runtime = runtime();
    let error = Arc::new(RuntimeErrorState::default());
    let opened = Arc::new(AtomicBool::new(false));
    let mut owner = AsyncWriterOwner::new(
        Arc::new(PanickingAbortExecution {
            catalog_handle: catalog_handle(),
            opened: Arc::clone(&opened),
        }),
        request(),
        AsyncWriterQueueConfig::default(),
        Box::new(|rows, _| Ok(rows)),
    );
    owner
        .bind(
            runtime.services().sink_io().clone(),
            Arc::clone(&error),
            None,
        )
        .expect("bind async writer");
    wait_until(|| opened.load(Ordering::Acquire));
    owner.request_abort();

    wait_until(|| owner.is_done());
    assert!(
        error.error().is_none(),
        "abort cleanup cannot create an execution origin"
    );
    let failure = joined_failure(&mut owner).expect("the abort panic");
    assert!(
        matches!(failure.cause(), crate::runtime::task::ExecutionFailureCause::Writer(source)
        if matches!(source.cause(), WriterFailure::Panicked { operation: Some(ConnectorOperation::AbortWriter), .. }))
    );
}

#[test]
fn originating_failure_is_visible_while_abort_waits_and_cleanup_cannot_replace_it() {
    struct GatedAbort(Arc<tokio::sync::Semaphore>);
    #[async_trait::async_trait]
    impl ConnectorBatchWriter for GatedAbort {
        async fn append(&mut self, _: RecordBatch) -> Result<(), ConnectorError> {
            Ok(())
        }
        async fn finish(&mut self) -> Result<Vec<ConnectorCommitFragment>, ConnectorError> {
            Ok(Vec::new())
        }
        async fn abort(&mut self) -> Result<(), ConnectorError> {
            self.0.acquire().await.unwrap().forget();
            Err(ConnectorError::new(
                ConnectorErrorKind::PermissionDenied,
                "private-cleanup-credential-marker",
            ))
        }
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let mut writer = GatedAbort(Arc::clone(&gate));
        let shared = WriterShared::<()>::new();
        let runtime_error = RuntimeErrorState::default();
        let source =
            ConnectorError::new(ConnectorErrorKind::CorruptData, "original finish failure");
        let primary: ExecutionFailure =
            ConnectorCallFailure::new(ConnectorOperation::FinishWriter, source).into();
        let mut failure = Box::pin(fail_with_abort(
            &mut writer,
            primary.clone(),
            &shared,
            AsyncWriterQueueConfig::default(),
            &runtime_error,
        ));
        assert!(futures::poll!(failure.as_mut()).is_pending());
        assert_eq!(runtime_error.error(), Some(primary.clone()));
        assert_eq!(*shared.error.lock().unwrap(), Some(primary.clone()));
        assert!(
            !shared.done.load(Ordering::Acquire),
            "failure publication is not actual owner exit"
        );
        gate.add_permits(1);
        assert!(futures::poll!(failure.as_mut()).is_ready());
        assert_eq!(runtime_error.error(), Some(primary.clone()));
        assert_eq!(*shared.error.lock().unwrap(), Some(primary));
        let cleanup = shared.take_abort_failure().expect("returned abort error");
        let diagnostic = cleanup.safe_detail();
        assert!(diagnostic.as_str().contains("reason 4:3"));
        assert!(
            !diagnostic
                .as_str()
                .contains("private-cleanup-credential-marker")
        );
    });
}

#[test]
fn abort_failure_is_observable_and_finish_is_never_invoked() {
    let calls = Arc::new(Calls::default());
    let config = AsyncWriterQueueConfig {
        max_batches: 1,
        max_rows: 4,
        max_bytes: 1024,
        abort_timeout: Duration::from_secs(1),
    };
    let (mut owner, error, _tracker, _runtime) =
        owner(Arc::clone(&calls), None, false, true, config);
    wait_until(|| calls.opened.load(Ordering::Relaxed) == 1);
    owner.request_abort();
    let original = joined_failure(&mut owner).expect("the returned abort error");
    assert!(owner.is_done());
    assert_eq!(
        calls.aborted.load(Ordering::Relaxed),
        1,
        "failed call is never repolled/reissued"
    );
    assert_eq!(calls.finished.load(Ordering::Relaxed), 0);
    assert!(
        error.error().is_none(),
        "abort returned error is secondary cleanup"
    );
    assert_eq!(abort_error_kind(&original), ConnectorErrorKind::Internal);
}

#[test]
fn abort_deadline_reports_failure_without_discarding_actual_exit() {
    struct HangingAbortExecution {
        catalog: CatalogHandle,
        opened: Arc<AtomicBool>,
        writer: HangingAbortWriter,
    }

    #[async_trait::async_trait]
    impl ConnectorWriteExecution for HangingAbortExecution {
        fn catalog_handle(&self) -> &CatalogHandle {
            &self.catalog
        }

        async fn open_writer(
            &self,
            _request: ConnectorOpenWriterRequest,
        ) -> Result<Box<dyn ConnectorBatchWriter>, ConnectorError> {
            self.opened.store(true, Ordering::Release);
            Ok(Box::new(self.writer.clone()))
        }
    }

    #[derive(Clone)]
    struct HangingAbortWriter {
        started: Arc<AtomicBool>,
        gate: Arc<Notify>,
        refuse: bool,
    }

    #[async_trait::async_trait]
    impl ConnectorBatchWriter for HangingAbortWriter {
        async fn append(&mut self, _batch: RecordBatch) -> Result<(), ConnectorError> {
            Ok(())
        }

        async fn finish(&mut self) -> Result<Vec<ConnectorCommitFragment>, ConnectorError> {
            Ok(Vec::new())
        }

        async fn abort(&mut self) -> Result<(), ConnectorError> {
            self.started.store(true, Ordering::Release);
            self.gate.notified().await;
            if self.refuse {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::PermissionDenied,
                    "late delete refusal",
                ));
            }
            Ok(())
        }
    }

    for refuse in [false, true] {
        let runtime = runtime();
        let error = Arc::new(RuntimeErrorState::default());
        let opened = Arc::new(AtomicBool::new(false));
        let started = Arc::new(AtomicBool::new(false));
        let gate = Arc::new(Notify::new());
        let timeout = Duration::from_millis(20);
        let mut owner = AsyncWriterOwner::new(
            Arc::new(HangingAbortExecution {
                catalog: catalog_handle(),
                opened: Arc::clone(&opened),
                writer: HangingAbortWriter {
                    started: Arc::clone(&started),
                    gate: Arc::clone(&gate),
                    refuse,
                },
            }),
            request(),
            AsyncWriterQueueConfig {
                abort_timeout: timeout,
                ..AsyncWriterQueueConfig::default()
            },
            Box::new(|rows, _| Ok(rows)),
        );
        owner
            .bind(
                runtime.services().sink_io().clone(),
                Arc::clone(&error),
                None,
            )
            .expect("bind async writer");
        wait_until(|| opened.load(Ordering::Acquire));
        owner.request_abort();
        wait_until(|| started.load(Ordering::Acquire));
        // Let the diagnostic deadline pass while the abort is still running.
        std::thread::sleep(5 * timeout);
        assert!(!owner.is_done());
        assert!(!owner.actor_exited());
        let observed = owner.observe_actor_exit();
        assert!(matches!(observed.progress, ExitProgress::Pending(_)));
        assert!(observed.failure.is_none(), "the deadline is only logged");
        assert!(owner.shared.abort_failure.lock().unwrap().is_none());
        assert!(
            error.error().is_none(),
            "cleanup deadline cannot originate Task failure"
        );
        gate.notify_one();
        let failure = joined_failure(&mut owner);
        assert_eq!(
            failure.as_ref().map(abort_error_kind),
            refuse.then_some(ConnectorErrorKind::PermissionDenied)
        );
        assert!(error.error().is_none());
        assert!(owner.is_done());
        assert!(owner.take_output().is_none());
    }
}

#[test]
fn actual_actor_finish_refines_peer_but_abort_failure_only_reports_cleanup() {
    use crate::runtime::task_control::test_support::Owner;
    use novarocks_execution_types::{
        AbortCause, TaskConclusionPort, TaskConclusionProposal, TaskFailurePhase,
    };
    struct Execution {
        catalog: CatalogHandle,
        opened: Arc<AtomicBool>,
        calls: Arc<Calls>,
        fail_finish: bool,
    }
    struct Writer {
        calls: Arc<Calls>,
        fail_finish: bool,
    }
    #[async_trait::async_trait]
    impl ConnectorWriteExecution for Execution {
        fn catalog_handle(&self) -> &CatalogHandle {
            &self.catalog
        }
        async fn open_writer(
            &self,
            _: ConnectorOpenWriterRequest,
        ) -> Result<Box<dyn ConnectorBatchWriter>, ConnectorError> {
            self.opened.store(true, Ordering::Release);
            Ok(Box::new(Writer {
                calls: self.calls.clone(),
                fail_finish: self.fail_finish,
            }))
        }
    }
    #[async_trait::async_trait]
    impl ConnectorBatchWriter for Writer {
        async fn append(&mut self, _: RecordBatch) -> Result<(), ConnectorError> {
            Ok(())
        }
        async fn finish(&mut self) -> Result<Vec<ConnectorCommitFragment>, ConnectorError> {
            self.calls.finished.fetch_add(1, Ordering::SeqCst);
            if self.fail_finish {
                Err(ConnectorError::new(
                    ConnectorErrorKind::CorruptData,
                    "original finish corruption",
                ))
            } else {
                Ok(vec![])
            }
        }
        async fn abort(&mut self) -> Result<(), ConnectorError> {
            self.calls.aborted.fetch_add(1, Ordering::SeqCst);
            Err(ConnectorError::new(
                ConnectorErrorKind::PermissionDenied,
                "independent abort failure",
            ))
        }
    }
    for required in [true, false] {
        let runtime = runtime();
        let task = Owner::new();
        task.submit(TaskConclusionProposal::Aborted(AbortCause::PeerTaskFailed));
        let accepted = task.accepted().unwrap();
        let signal = Arc::new(RuntimeErrorState::for_task(Arc::new(
            task.view(TaskFailurePhase::Execution),
        )));
        let calls = Arc::new(Calls::default());
        let opened = Arc::new(AtomicBool::new(false));
        let mut owner = AsyncWriterOwner::new(
            Arc::new(Execution {
                catalog: catalog_handle(),
                opened: opened.clone(),
                calls: calls.clone(),
                fail_finish: required,
            }),
            request(),
            AsyncWriterQueueConfig::default(),
            Box::new(|rows, _| Ok(rows)),
        );
        owner
            .bind(runtime.services().sink_io().clone(), signal.clone(), None)
            .unwrap();
        wait_until(|| opened.load(Ordering::Acquire));
        if required {
            owner.request_finish().unwrap();
        } else {
            owner.request_abort();
        }
        let cleanup = joined_failure(&mut owner).expect("the actual abort error");
        assert_eq!(
            abort_error_kind(&cleanup),
            ConnectorErrorKind::PermissionDenied
        );
        assert!(owner.is_done());
        assert_eq!(calls.aborted.load(Ordering::SeqCst), 1);
        assert_eq!(calls.finished.load(Ordering::SeqCst), usize::from(required));
        let current = task.accepted().unwrap();
        if required {
            let original = owner.error().expect("actual required finish origin");
            assert!(
                current
                    .originating_failure()
                    .unwrap()
                    .same_occurrence(&original)
            );
            assert!(!Arc::ptr_eq(&accepted, &current));
        } else {
            assert!(Arc::ptr_eq(&accepted, &current));
            assert!(owner.error().is_none());
        }
    }
}

#[test]
fn lifecycle_poll_panic_drops_actual_future_once_before_reusing_writer_for_abort() {
    struct FutureDrop {
        polls: Arc<AtomicUsize>,
        drops: Arc<AtomicUsize>,
    }
    impl std::future::Future for FutureDrop {
        type Output = Result<(), ConnectorError>;
        fn poll(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Self::Output> {
            self.polls.fetch_add(1, Ordering::SeqCst);
            panic!("actual future poll panic");
        }
    }
    impl Drop for FutureDrop {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime.block_on(async {
        let polls = Arc::new(AtomicUsize::new(0));
        let drops = Arc::new(AtomicUsize::new(0));
        let shared = WriterShared::<()>::new();
        let signal = RuntimeErrorState::default();
        let result = await_lifecycle(
            || FutureDrop {
                polls: polls.clone(),
                drops: drops.clone(),
            },
            &shared,
            &signal,
            WriterPhase::Append,
            None,
        )
        .await;
        let AwaitResult::Panicked(original) = result else {
            panic!("the poll panic is returned to the writer's caller");
        };
        assert!(signal.error().unwrap().same_occurrence(&original));
        assert_eq!(polls.load(Ordering::SeqCst), 1);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert!(signal.local_exit_fault().is_none());
    });
}

#[test]
fn append_panic_with_a_panicking_payload_releases_its_batch_and_exits() {
    struct Secondary {
        batch: std::mem::ManuallyDrop<RecordBatch>,
        dropped: Arc<AtomicUsize>,
    }
    impl Drop for Secondary {
        fn drop(&mut self) {
            self.dropped.fetch_add(1, Ordering::SeqCst);
            unsafe { std::mem::ManuallyDrop::drop(&mut self.batch) };
        }
    }
    struct Primary {
        batch: std::mem::ManuallyDrop<RecordBatch>,
        dropped: Arc<AtomicUsize>,
        secondary: Arc<AtomicUsize>,
    }
    impl Drop for Primary {
        fn drop(&mut self) {
            self.dropped.fetch_add(1, Ordering::SeqCst);
            let batch = unsafe { std::mem::ManuallyDrop::take(&mut self.batch) };
            std::panic::panic_any(Secondary {
                batch: std::mem::ManuallyDrop::new(batch),
                dropped: self.secondary.clone(),
            });
        }
    }
    struct Execution {
        catalog: CatalogHandle,
        calls: Arc<Calls>,
        primary: Arc<AtomicUsize>,
        secondary: Arc<AtomicUsize>,
    }
    struct Writer {
        calls: Arc<Calls>,
        primary: Arc<AtomicUsize>,
        secondary: Arc<AtomicUsize>,
    }
    #[async_trait::async_trait]
    impl ConnectorWriteExecution for Execution {
        fn catalog_handle(&self) -> &CatalogHandle {
            &self.catalog
        }
        async fn open_writer(
            &self,
            _: ConnectorOpenWriterRequest,
        ) -> Result<Box<dyn ConnectorBatchWriter>, ConnectorError> {
            Ok(Box::new(Writer {
                calls: self.calls.clone(),
                primary: self.primary.clone(),
                secondary: self.secondary.clone(),
            }))
        }
    }
    #[async_trait::async_trait]
    impl ConnectorBatchWriter for Writer {
        async fn append(&mut self, batch: RecordBatch) -> Result<(), ConnectorError> {
            self.calls.append_started.fetch_add(1, Ordering::SeqCst);
            std::panic::panic_any(Primary {
                batch: std::mem::ManuallyDrop::new(batch),
                dropped: self.primary.clone(),
                secondary: self.secondary.clone(),
            });
        }
        async fn finish(&mut self) -> Result<Vec<ConnectorCommitFragment>, ConnectorError> {
            self.calls.finished.fetch_add(1, Ordering::SeqCst);
            Ok(vec![])
        }
        async fn abort(&mut self) -> Result<(), ConnectorError> {
            self.calls.aborted.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    let runtime = runtime();
    let signal = Arc::new(RuntimeErrorState::default());

    let calls = Arc::new(Calls::default());
    let primary = Arc::new(AtomicUsize::new(0));
    let secondary = Arc::new(AtomicUsize::new(0));
    let mut owner = AsyncWriterOwner::new(
        Arc::new(Execution {
            catalog: catalog_handle(),
            calls: calls.clone(),
            primary: primary.clone(),
            secondary: secondary.clone(),
        }),
        request(),
        AsyncWriterQueueConfig::default(),
        Box::new(|rows, _| Ok(rows)),
    );
    owner
        .bind(runtime.services().sink_io().clone(), signal.clone(), None)
        .unwrap();
    let batch = batch(3);
    let original = Arc::downgrade(batch.column(0));
    let bytes = crate::exec::chunk::record_batch_bytes(&batch);
    owner.enqueue(batch, bytes).unwrap();
    assert!(joined_failure(&mut owner).is_none());
    assert!(owner.is_done());
    assert_eq!(calls.append_started.load(Ordering::SeqCst), 1);
    assert_eq!(calls.finished.load(Ordering::SeqCst), 0);
    assert_eq!(calls.aborted.load(Ordering::SeqCst), 1);
    assert_eq!(primary.load(Ordering::SeqCst), 1);
    assert_eq!(secondary.load(Ordering::SeqCst), 1);
    assert_eq!(owner.queued_usage(), (0, 0));
    assert!(original.upgrade().is_none());
    let cause = signal.error().expect("the append panic fails the writer");
    assert!(owner.error().unwrap().same_occurrence(&cause));
    assert!(!owner.can_accept());
    let refusal = match owner.try_reserve_input(1, 0, None, 0, 0) {
        Err(cause) => cause,
        Ok(_) => panic!("a failed writer cannot accept new input"),
    };
    assert!(refusal.same_occurrence(&cause));
    assert!(signal.local_exit_fault().is_none());
}

#[test]
fn panicking_failure_observer_does_not_stop_abort_or_exit() {
    for runtime_notice in [true, false] {
        let calls = Arc::new(Calls::default());
        let gate = Arc::new(Notify::new());
        let (mut owner, signal, _tracker, _runtime) = owner(
            calls.clone(),
            Some(gate.clone()),
            true,
            false,
            AsyncWriterQueueConfig::default(),
        );
        let observable = if runtime_notice {
            signal.stop_observable()
        } else {
            owner.observable()
        };
        let observed_signal = Arc::downgrade(&signal);
        let panicked = Arc::new(AtomicBool::new(false));
        let first = panicked.clone();
        observable.add_observer(Arc::new(move || {
            let failed = observed_signal
                .upgrade()
                .is_some_and(|signal| signal.error().is_some());
            if failed && !first.swap(true, Ordering::AcqRel) {
                panic!("failure observer panic");
            }
        }));
        let input = batch(3);
        let array = Arc::downgrade(input.column(0));
        let bytes = crate::exec::chunk::record_batch_bytes(&input);
        owner.enqueue(input, bytes).unwrap();
        gate.notify_one();
        let secondary = joined_failure(&mut owner).expect("the observer panic");
        assert!(panicked.load(Ordering::Acquire));
        assert!(
            matches!(secondary.cause(), crate::runtime::task::ExecutionFailureCause::Writer(source)
            if matches!(source.cause(), WriterFailure::Panicked { operation: None, .. }))
        );
        assert!(owner.is_done());
        assert_eq!(calls.append_started.load(Ordering::SeqCst), 1);
        assert_eq!(calls.aborted.load(Ordering::SeqCst), 1);
        assert_eq!(owner.queued_usage(), (0, 0));
        assert!(array.upgrade().is_none());
        let original = signal.error().unwrap();
        assert!(owner.error().unwrap().same_occurrence(&original));
        assert!(
            matches!(original.cause(), crate::runtime::task::ExecutionFailureCause::Connector(source)
            if source.operation() == ConnectorOperation::AppendWriter)
        );
    }
}

#[test]
fn abort_that_cannot_delete_every_file_ends_the_actor_and_reports_only_real_deletions() {
    #[derive(Default)]
    struct Files {
        staged: Vec<&'static str>,
        deleted: Vec<&'static str>,
    }
    struct Execution {
        catalog: CatalogHandle,
        opened: Arc<AtomicBool>,
        files: Arc<Mutex<Files>>,
        refusal: ConnectorError,
    }
    struct Writer {
        files: Arc<Mutex<Files>>,
        refusal: ConnectorError,
    }
    #[async_trait::async_trait]
    impl ConnectorWriteExecution for Execution {
        fn catalog_handle(&self) -> &CatalogHandle {
            &self.catalog
        }
        async fn open_writer(
            &self,
            _: ConnectorOpenWriterRequest,
        ) -> Result<Box<dyn ConnectorBatchWriter>, ConnectorError> {
            self.opened.store(true, Ordering::Release);
            Ok(Box::new(Writer {
                files: self.files.clone(),
                refusal: self.refusal.clone(),
            }))
        }
    }
    #[async_trait::async_trait]
    impl ConnectorBatchWriter for Writer {
        async fn append(&mut self, _: RecordBatch) -> Result<(), ConnectorError> {
            Ok(())
        }
        async fn finish(&mut self) -> Result<Vec<ConnectorCommitFragment>, ConnectorError> {
            panic!("an aborted writer must not finish")
        }
        async fn abort(&mut self) -> Result<(), ConnectorError> {
            let mut files = self.files.lock().unwrap();
            let first = files.staged.remove(0);
            files.deleted.push(first);
            Err(self.refusal.clone())
        }
    }
    for (kind, detail) in [
        (ConnectorErrorKind::PermissionDenied, "delete refused"),
        (
            ConnectorErrorKind::DeadlineExceeded,
            "cleanup budget exhausted",
        ),
    ] {
        let runtime = runtime();
        let signal = Arc::new(RuntimeErrorState::default());
        let opened = Arc::new(AtomicBool::new(false));
        let files = Arc::new(Mutex::new(Files {
            staged: vec!["a", "b", "c"],
            deleted: Vec::new(),
        }));
        let mut owner = AsyncWriterOwner::new(
            Arc::new(Execution {
                catalog: catalog_handle(),
                opened: opened.clone(),
                files: files.clone(),
                refusal: ConnectorError::new(kind, detail),
            }),
            request(),
            AsyncWriterQueueConfig::default(),
            Box::new(|rows, _| Ok(rows)),
        );
        owner
            .bind(runtime.services().sink_io().clone(), signal.clone(), None)
            .unwrap();
        wait_until(|| opened.load(Ordering::Acquire));
        owner.request_abort();
        let failure = joined_failure(&mut owner).expect("the abort error");
        assert_eq!(abort_error_kind(&failure), kind);
        assert!(failure.detail().contains(detail));
        assert!(owner.is_done());
        assert!(owner.take_output().is_none());
        assert!(signal.error().is_none());
        let files = files.lock().unwrap();
        assert_eq!(files.deleted, ["a"]);
        assert_eq!(
            files.staged,
            ["b", "c"],
            "abort runs once and undeleted files stay recorded"
        );
    }
}
