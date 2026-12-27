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

//! Terminal publication and the actor's real return.

use super::*;
use crate::exec::pipeline::operator_exit::test_support::ExitProbe;

fn terminal_observation_owner() -> AsyncWriterOwner<u64> {
    AsyncWriterOwner::new(
        Arc::new(ControlledExecution {
            catalog_handle: catalog_handle(),
            calls: Arc::new(Calls::default()),
            append_gate: None,
            fail_append: false,
            fail_abort: false,
        }),
        request(),
        AsyncWriterQueueConfig::default(),
        Box::new(|rows, _| Ok(rows)),
    )
}

fn is_missing_terminal(error: &ExecutionFailure) -> bool {
    matches!(error.cause(), crate::runtime::task::ExecutionFailureCause::Writer(cause)
        if matches!(cause.cause(), WriterFailure::MissingTerminalOutcome))
}

#[test]
fn original_split_observations_have_a_false_missing_cut_with_a_real_publisher() {
    use std::task::Poll;

    let owner = terminal_observation_owner();
    let empty = owner.take_output();
    let shared = Arc::clone(&owner.shared);
    let publisher = std::thread::spawn(move || shared.publish_terminal_success(17, None).unwrap());
    let publication = publisher.join();
    // The real publication has actually completed between the old two
    // consumer reads. The old branch would report missing despite the
    // original output still being available to the single consumer.
    let legacy_missing = empty.is_none() && owner.is_done();
    let actual = owner.poll_output();
    publication.unwrap();
    assert!(legacy_missing);
    assert_eq!(actual.unwrap(), Poll::Ready(17));
}

#[test]
fn empty_terminal_observation_cannot_race_success_publication() {
    use std::sync::{TryLockError, mpsc};
    use std::task::Poll;

    let owner = terminal_observation_owner();
    let shared = Arc::clone(&owner.shared);
    let (reached_tx, reached_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    let release_observed = Arc::new(AtomicBool::new(false));
    let released = Arc::clone(&release_observed);
    let first = AtomicBool::new(true);
    assert!(
        shared
            .empty_result_observed
            .set(Arc::new(move || {
                if first.swap(false, Ordering::AcqRel) {
                    let _ = reached_tx.send(());
                    let received = release_rx
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(5))
                        .is_ok();
                    released.store(received, Ordering::Release);
                }
            }))
            .is_ok()
    );
    let consumer = std::thread::spawn(move || {
        let observation = owner.poll_output();
        (owner, observation)
    });
    // Pause after the real empty take, before the real done load. The
    // publisher must wait at its original result mutex, not an extra gate.
    let reached = reached_rx.recv_timeout(Duration::from_secs(5));
    let (blocked_tx, blocked_rx) = mpsc::channel();
    let publisher = std::thread::spawn(move || {
        let blocked = matches!(shared.result.try_lock(), Err(TryLockError::WouldBlock));
        let _ = blocked_tx.send(blocked);
        shared.publish_terminal_success(17, None).unwrap();
    });
    let blocked = blocked_rx.recv_timeout(Duration::from_secs(5));
    let _ = release_tx.send(());
    // Release and actually join both owners before any assertion, even
    // when a checkpoint or the observed lock contract failed.
    let consumer_result = consumer.join();
    let publisher_result = publisher.join();
    let (owner, initial) = consumer_result.unwrap();
    publisher_result.unwrap();
    assert!(reached.is_ok());
    assert!(blocked.unwrap());
    assert!(release_observed.load(Ordering::Acquire));
    assert!(matches!(initial, Ok(Poll::Pending)));
    assert_eq!(owner.poll_output().unwrap(), Poll::Ready(17));
}

#[test]
fn terminal_observation_preserves_cause_published_after_initial_error_check() {
    let owner = terminal_observation_owner();
    assert!(owner.error().is_none());
    let original: ExecutionFailure = ConnectorCallFailure::new(
        ConnectorOperation::FinishWriter,
        ConnectorError::new(
            ConnectorErrorKind::Unavailable,
            "original finish failure after driver error check",
        ),
    )
    .into();
    let runtime_error = RuntimeErrorState::default();
    owner.shared.set_error(original.clone(), &runtime_error);
    owner.shared.set_done();
    let observed = owner.poll_output().unwrap_err();
    assert!(observed.same_occurrence(&original));
    assert!(runtime_error.error().unwrap().same_occurrence(&original));
    assert!(!is_missing_terminal(&observed));
}

#[test]
fn true_missing_terminal_and_second_consumption_keep_the_original_failure() {
    use std::task::Poll;

    let missing = terminal_observation_owner();
    assert_eq!(missing.poll_output().unwrap(), Poll::Pending);
    missing.shared.set_done();
    assert!(is_missing_terminal(&missing.poll_output().unwrap_err()));

    let produced = terminal_observation_owner();
    produced.shared.publish_terminal_success(17, None).unwrap();
    assert_eq!(produced.poll_output().unwrap(), Poll::Ready(17));
    assert!(is_missing_terminal(&produced.poll_output().unwrap_err()));
    let runtime_error = RuntimeErrorState::default();
    produced.shared.ensure_terminal_outcome(&runtime_error);
    assert!(
        runtime_error.error().is_none(),
        "single consumer ownership does not erase the actor's actual production fact"
    );
}

#[test]
fn consumed_terminal_result_still_satisfies_actor_exit_contract() {
    let shared = WriterShared::<u64>::new();
    let runtime_error = RuntimeErrorState::default();

    shared.publish_terminal_success(17, None).unwrap();
    assert_eq!(shared.result.lock().expect("result lock").take(), Some(17));

    // The sink-I/O task runs this check only after the actor future exits.
    // A consumer is allowed to have drained the result slot by then.
    shared.ensure_terminal_outcome(&runtime_error);
    assert!(runtime_error.error().is_none());
    assert!(
        shared.terminal_result_produced.load(Ordering::Acquire),
        "terminal production is a monotonic event, not result-slot occupancy"
    );
}

#[test]
fn successful_terminal_notification_observes_result_and_done_together() {
    let calls = Arc::new(Calls::default());
    let execution = Arc::new(ControlledExecution {
        catalog_handle: catalog_handle(),
        calls,
        append_gate: None,
        fail_append: false,
        fail_abort: false,
    });
    let mut owner = AsyncWriterOwner::new(
        execution,
        request(),
        AsyncWriterQueueConfig::default(),
        Box::new(|rows, _| Ok(rows)),
    );
    let observations = Arc::new(Mutex::new(Vec::new()));
    let observed_shared = Arc::clone(&owner.shared);
    let observed_values = Arc::clone(&observations);
    owner.observable().add_observer(Arc::new(move || {
        let result = *observed_shared.result.lock().expect("result lock");
        if result.is_some() {
            observed_values
                .lock()
                .expect("terminal observations lock")
                .push((observed_shared.done.load(Ordering::Acquire), result));
        }
    }));

    let runtime = runtime();
    owner
        .bind(
            runtime.services().sink_io().clone(),
            Arc::new(RuntimeErrorState::default()),
            None,
        )
        .expect("bind writer actor");
    owner.request_finish().expect("request writer finish");
    wait_until(|| owner.is_done());

    assert_eq!(
        observations.lock().expect("observations lock").as_slice(),
        &[(true, Some(0))],
        "the real actor path must never notify result visibility before semantic completion"
    );
}

#[test]
fn semantic_terminal_latch_does_not_prove_executor_wrapper_exit() {
    let calls = Arc::new(Calls::default());
    let execution = Arc::new(ControlledExecution {
        catalog_handle: catalog_handle(),
        calls,
        append_gate: None,
        fail_append: false,
        fail_abort: false,
    });
    let mut owner = AsyncWriterOwner::new(
        execution,
        request(),
        AsyncWriterQueueConfig::default(),
        Box::new(|rows, _| Ok(rows)),
    );
    let runtime = runtime();
    owner.join = Some(
        runtime
            .services()
            .sink_io()
            .spawn_task_actor(
                &Arc::new(RuntimeErrorState::default()),
                None,
                None,
                || async {
                    std::future::pending::<()>().await;
                },
            )
            .unwrap(),
    );

    owner.shared.set_done();

    assert!(
        !owner.join.as_ref().expect("test join handle").is_finished(),
        "the executor wrapper must still be pending for this regression"
    );
    assert!(
        owner.is_done(),
        "semantic writer completion remains observable before wrapper exit"
    );
    assert!(
        !owner.actor_exited(),
        "the writer task still owns its wrapper"
    );
    owner.join.take().expect("test join handle").abort();
}

#[test]
fn worker_consumes_actor_join_failure_before_exit_is_ready() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime.block_on(async {
        for panic in [false, true] {
            let mut owner = AsyncWriterOwner::new(
                Arc::new(ControlledExecution {
                    catalog_handle: catalog_handle(),
                    calls: Arc::new(Calls::default()),
                    append_gate: None,
                    fail_append: false,
                    fail_abort: false,
                }),
                request(),
                AsyncWriterQueueConfig::default(),
                Box::new(|rows, _| Ok(rows)),
            );
            let (exit, exited) = tokio::sync::oneshot::channel::<()>();
            let handle = tokio::spawn(async move {
                exited.await.unwrap();
                panic!("writer wrapper panic");
            });
            let abort = handle.abort_handle();
            owner.install_terminal_actor_for_test(handle);
            let probe = ExitProbe::new();
            assert!(owner.poll_exit(&mut probe.context()).is_pending());
            if panic {
                exit.send(()).unwrap();
            } else {
                abort.abort();
            }
            tokio::task::yield_now().await;
            assert!(probe.wakes() > 0, "a failed join wakes the exit");
            let Poll::Ready(Err(error)) = owner.poll_exit(&mut probe.context()) else {
                panic!("a failed join is one returned exit error");
            };
            assert!(
                matches!(error.cause(), crate::runtime::task::ExecutionFailureCause::Writer(source)
                if matches!(source.cause(), WriterFailure::Panicked { .. }) == panic)
            );
            for _ in 0..3 {
                assert!(
                    matches!(owner.poll_exit(&mut probe.context()), Poll::Ready(Ok(()))),
                    "worker consumes original join failure once"
                );
            }
        }
    });
}

#[test]
fn worker_retains_successful_actor_exit_only_after_its_actual_return() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime.block_on(async {
        let mut owner = AsyncWriterOwner::new(
            Arc::new(ControlledExecution {
                catalog_handle: catalog_handle(),
                calls: Arc::new(Calls::default()),
                append_gate: None,
                fail_append: false,
                fail_abort: false,
            }),
            request(),
            AsyncWriterQueueConfig::default(),
            Box::new(|rows, _| Ok(rows)),
        );
        let returned = Arc::new(AtomicBool::new(false));
        struct Returned(Arc<AtomicBool>);
        impl Drop for Returned {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }
        let (release, wait) = tokio::sync::oneshot::channel::<()>();
        let guard = Returned(Arc::clone(&returned));
        let handle = tokio::spawn(async move {
            let _guard = guard;
            wait.await.unwrap();
        });
        owner.install_terminal_actor_for_test(handle);
        assert!(
            owner.is_done(),
            "logical terminal notification precedes real exit"
        );
        assert!(!owner.actor_exited());
        assert!(!returned.load(Ordering::Acquire));
        let probe = ExitProbe::new();
        assert!(owner.poll_exit(&mut probe.context()).is_pending());
        release.send(()).unwrap();
        while !owner.actor_exited() {
            tokio::task::yield_now().await;
        }
        for _ in 0..3 {
            assert!(matches!(
                owner.poll_exit(&mut probe.context()),
                Poll::Ready(Ok(()))
            ));
            assert!(returned.load(Ordering::Acquire));
        }
    });
}

#[test]
fn never_polled_executor_cancellation_releases_the_accepted_queue_and_typed_funding() {
    use crate::exec::chunk::{Chunk, typed_fixture};
    use crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory;
    use novarocks_scalar_types::{FunctionValueType, ValueTypeStorageLifetime};
    let runtime = runtime();
    let executor = runtime.services().sink_io().clone();
    let (entered, entering) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    // This is the real one-worker sink executor. The original writer task
    // cannot run before its external cancellation request is installed.
    let blocker = executor
        .spawn_task_actor(
            &Arc::new(RuntimeErrorState::default()),
            None,
            None,
            || async move {
                entered.send(()).unwrap();
                let _ = released.recv();
            },
        )
        .unwrap();
    let reached = entering.recv_timeout(Duration::from_secs(5));
    if reached.is_err() {
        drop(release);
        let _ = futures::executor::block_on(blocker);
        panic!("the actual sink executor did not reach its gate");
    }
    let calls = Arc::new(Calls::default());
    let signal = Arc::new(RuntimeErrorState::default());
    let tracker = LayoutProbe::new("never-polled accepted writer funding");
    let mut owner = AsyncWriterOwner::new(
        Arc::new(ControlledExecution {
            catalog_handle: catalog_handle(),
            calls: calls.clone(),
            append_gate: None,
            fail_append: false,
            fail_abort: false,
        }),
        request(),
        AsyncWriterQueueConfig::default(),
        Box::new(|rows, _| Ok(rows)),
    );
    owner.bind(executor.clone(), signal.clone(), None).unwrap();
    let factory = try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        tracker.clone(),
        signal.clone(),
    )
    .unwrap();
    let original = batch(3);
    let array = Arc::downgrade(original.column(0));
    let declared = typed_fixture::layout(
        original.schema(),
        &[novarocks_local_program::SlotId::new(1)],
        &[FunctionValueType::new(DataType::Int32, false)],
    );
    let schema = factory.create_compiled_chunk_schema(&declared).unwrap();
    let input_owner = factory.begin_typed_construction(&schema).unwrap();
    let input = Chunk::try_new_typed_record_batch_owned_observed::<ConstructionFailure, _, _>(
        original,
        schema.clone(),
        ValueTypeStorageLifetime::pure(),
        input_owner.storage_lifetime(),
        |layout| input_owner.request(layout),
        |step| input_owner.observe(0, &[], step),
    )
    .unwrap();
    let projection = input.into_batch_projection();
    let bytes = crate::exec::chunk::record_batch_bytes(projection.record_batch());
    let reservation = owner.try_reserve_input(3, bytes, None, 0, bytes).unwrap();
    let copy_owner = factory
        .begin_typed_construction(projection.chunk_schema())
        .unwrap();
    let append = WriterAppendBatch::try_new(projection, copy_owner.as_ref()).unwrap();
    drop((copy_owner, input_owner, schema, declared, factory));
    reservation.send(append).unwrap();
    let funding_before = tracker.current();
    let queued_before = owner.queued_usage();
    let handle = owner.join.as_ref().unwrap().abort_handle();
    handle.abort();
    drop(release);
    // Release and really join the gate before any behavioral assertion.
    let gate_exit = futures::executor::block_on(blocker);
    wait_until(|| owner.join.as_ref().unwrap().is_finished());
    let failure = joined_failure(&mut owner);
    assert!(gate_exit.is_ok());
    assert_eq!(
        calls.opened.load(Ordering::SeqCst),
        0,
        "the connector was never polled"
    );
    assert_eq!(calls.append_started.load(Ordering::SeqCst), 0);
    assert_eq!(
        calls.aborted.load(Ordering::SeqCst),
        0,
        "no writer was constructed to abort"
    );
    assert_eq!(queued_before, (3, bytes));
    assert!(
        funding_before > i64::try_from(bytes).unwrap(),
        "the real schema/projection/copy and queue funding were accepted"
    );
    assert_eq!(tracker.current(), 0);
    assert_eq!(owner.queued_usage(), (0, 0));
    assert!(array.upgrade().is_none());
    let interrupted = |failure: &ExecutionFailure| {
        matches!(failure.cause(), crate::runtime::task::ExecutionFailureCause::Writer(source)
            if matches!(source.cause(), WriterFailure::ActorInterrupted))
    };
    assert!(interrupted(&failure.expect("the cancelled join")));
    assert!(
        interrupted(&owner.error().unwrap()),
        "an operator that is still running observes the interruption"
    );
    assert!(!owner.can_accept());
    assert!(owner.try_reserve_input(1, 0, None, 0, 0).is_err());
    assert!(
        signal.error().is_none(),
        "unstarted cancellation is not an OpenWriter failure"
    );
}

#[test]
fn pending_exit_wakes_its_caller_when_the_actor_returns() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime.block_on(async {
        let mut owner = terminal_observation_owner();
        let (release, wait) = tokio::sync::oneshot::channel::<()>();
        owner.install_terminal_actor_for_test(tokio::spawn(async move {
            wait.await.unwrap();
        }));
        let observable = owner.observable();
        let generation = observable.generation();
        let probe = ExitProbe::new();
        assert!(owner.poll_exit(&mut probe.context()).is_pending());
        let wakes = probe.wakes();
        release.send(()).unwrap();
        while !owner.actor_exited() {
            tokio::task::yield_now().await;
        }
        assert_eq!(probe.wakes(), wakes + 1);
        assert_eq!(
            observable.generation(),
            generation,
            "the exit does not signal the data path"
        );
        assert!(matches!(
            owner.poll_exit(&mut probe.context()),
            Poll::Ready(Ok(()))
        ));
    });
}

fn measured_frame(
    owner: &mut AsyncWriterOwner<u64>,
    readings: impl IntoIterator<Item = Option<u64>>,
) -> WriterActorFrame<u64> {
    let task = crate::runtime::task_control::test_support::Owner::new_measured();
    let view = task.view(novarocks_execution_types::TaskFailurePhase::Execution);
    view.execution_measurements()
        .unwrap()
        .set_cpu_readings(readings);
    WriterActorFrame::new(
        owner.start.take().unwrap(),
        owner.shared.clone(),
        owner.config,
        Arc::new(RuntimeErrorState::for_task(Arc::new(view))),
        None,
    )
}

#[test]
fn an_unpolled_writer_never_reads_the_clock() {
    let mut owner = terminal_observation_owner();
    let frame = measured_frame(&mut owner, []);
    let signal = frame.signal.clone();
    drop(supervise_actor(frame));
    assert!(owner.is_done());
    assert_eq!(
        signal
            .execution_measurements()
            .unwrap()
            .snapshot()
            .cpu_time_nanos,
        Some(0)
    );
}

#[test]
fn writer_polls_can_move_between_threads_without_charging_the_wait() {
    fn poll_once(mut actor: Pin<&mut (impl Future<Output = ()> + Send)>) -> Poll<()> {
        std::thread::scope(|scope| {
            scope
                .spawn(move || actor.as_mut().poll(&mut ExitProbe::new().context()))
                .join()
                .unwrap()
        })
    }
    let mut owner = terminal_observation_owner();
    let frame = measured_frame(&mut owner, [100, 111, 2, 7].map(Some));
    let signal = frame.signal.clone();
    let task = signal.execution_measurements().unwrap();
    let mut actor = Box::pin(supervise_actor(frame));
    assert!(poll_once(actor.as_mut()).is_pending());
    assert_eq!(task.snapshot().cpu_time_nanos, Some(11));
    assert!(!owner.is_done());
    owner.request_finish().unwrap();
    assert!(poll_once(actor.as_mut()).is_ready());
    assert_eq!(task.snapshot().cpu_time_nanos, Some(16));
    assert_eq!(owner.poll_output().unwrap(), Poll::Ready(0));
}

#[test]
fn a_failed_clock_read_blocks_success_but_cannot_replace_a_writer_panic() {
    for panics in [false, true] {
        let mut owner = terminal_observation_owner();
        let mut frame = measured_frame(&mut owner, [Some(100), None]);
        let signal = frame.signal.clone();
        if panics {
            frame.shared.phase(WriterPhase::Open);
            frame.future = Some(Box::pin(async {
                panic!("injected supervised writer panic")
            }));
        } else {
            owner.request_finish().unwrap();
        }
        let mut actor = Box::pin(supervise_actor(frame));
        assert!(
            actor
                .as_mut()
                .poll(&mut ExitProbe::new().context())
                .is_ready()
        );
        assert!(owner.is_done());
        assert!(owner.take_output().is_none());
        let primary = signal.error().unwrap();
        assert!(owner.error().unwrap().same_occurrence(&primary));
        if panics {
            assert!(
                primary
                    .detail()
                    .contains("injected supervised writer panic")
            );
            assert!(
                owner
                    .shared
                    .take_abort_failure()
                    .unwrap()
                    .detail()
                    .contains("thread CPU clock")
            );
        } else {
            assert!(primary.detail().contains("thread CPU clock"));
        }
    }
}

#[test]
fn a_timing_failure_wakes_the_idle_writer_for_abort() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let _entered = runtime.enter();
    let mut owner = terminal_observation_owner();
    let frame = measured_frame(&mut owner, [None, Some(2), Some(7)]);
    let signal = frame.signal.clone();
    let mut actor = Box::pin(supervise_actor(frame));
    let probe = ExitProbe::new();
    assert!(actor.as_mut().poll(&mut probe.context()).is_pending());
    assert!(probe.wakes() > 0);
    assert!(
        signal
            .error()
            .unwrap()
            .detail()
            .contains("thread CPU clock")
    );
    assert!(actor.as_mut().poll(&mut probe.context()).is_ready());
    assert!(owner.is_done());
    assert_eq!(
        signal
            .execution_measurements()
            .unwrap()
            .snapshot()
            .cpu_time_nanos,
        Some(5)
    );
}

#[test]
fn pending_append_keeps_its_owner_through_clock_failure_or_cancellation() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let _entered = runtime.enter();
    for cancel in [false, true] {
        let calls = Arc::new(Calls::default());
        let gate = Arc::new(Notify::new());
        let mut owner = AsyncWriterOwner::new(
            Arc::new(ControlledExecution {
                catalog_handle: catalog_handle(),
                calls: calls.clone(),
                append_gate: Some(gate.clone()),
                fail_append: false,
                fail_abort: false,
            }),
            request(),
            AsyncWriterQueueConfig::default(),
            Box::new(|rows, _| Ok(rows)),
        );
        let frame = measured_frame(
            &mut owner,
            [Some(100), cancel.then_some(111), Some(2), Some(7)],
        );
        let signal = frame.signal.clone();
        let task = signal.execution_measurements().unwrap();
        let mut actor = Box::pin(supervise_actor(frame));
        let input = batch(1);
        let bytes = crate::exec::chunk::record_batch_bytes(&input);
        owner.enqueue(input, bytes).unwrap();
        let probe = ExitProbe::new();
        assert!(actor.as_mut().poll(&mut probe.context()).is_pending());
        assert_eq!(calls.append_started.load(Ordering::Relaxed), 1);
        if cancel {
            owner.request_abort();
            assert!(signal.error().is_none());
        } else {
            assert!(
                signal
                    .error()
                    .unwrap()
                    .detail()
                    .contains("thread CPU clock")
            );
        }
        assert_eq!(owner.queued_usage(), (1, bytes));
        assert_eq!(calls.aborted.load(Ordering::Relaxed), 0);
        assert!(!owner.is_done());
        gate.notify_one();
        assert!(actor.as_mut().poll(&mut probe.context()).is_ready());
        assert!(owner.is_done());
        assert_eq!(calls.appended.load(Ordering::Relaxed), 1);
        assert_eq!(calls.aborted.load(Ordering::Relaxed), 1);
        assert_eq!(calls.finished.load(Ordering::Relaxed), 0);
        assert_eq!(owner.queued_usage(), (0, 0));
        assert_eq!(
            task.snapshot().cpu_time_nanos,
            Some(if cancel { 16 } else { 5 })
        );
    }
}
