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
use std::{
    sync::{atomic::AtomicUsize, mpsc},
    time::{Duration, Instant},
};

struct Probe(Arc<AtomicUsize>);
impl Drop for Probe {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::AcqRel);
    }
}
struct ApplyInput {
    entered: mpsc::SyncSender<()>,
    release: mpsc::Receiver<()>,
    _probe: Probe,
}
impl<T: Send + 'static> ConnectorOperationJob<T> {
    pub(crate) async fn finish_in(
        &mut self,
        destination: &mut Option<Result<T, ConnectorBlockingIoError>>,
    ) {
        *destination = match std::future::poll_fn(|cx| self.poll_progress(cx)).await {
            Ok(()) => self.try_take(),
            Err(error) => Some(Err(error)),
        };
    }
}
fn gated_apply(input: &mut ApplyInput) -> Option<usize> {
    input.entered.send(()).unwrap();
    input.release.recv_timeout(Duration::from_secs(5)).unwrap();
    Some(17)
}
fn assert_spawn_cause(error: &ConnectorBlockingIoError, expected: i32) {
    use std::error::Error;
    for view in [error as &dyn Error, error.original.as_ref() as &dyn Error] {
        let mut original = view.source();
        loop {
            let cause = original.expect("typed original executor error");
            if let Some(io) = cause.downcast_ref::<std::io::Error>() {
                assert_eq!(io.raw_os_error(), Some(expected));
                break;
            }
            original = cause.source();
        }
    }
}
#[tokio::test]
async fn delete_withdraws_the_unpublished_dispatch_input_and_retention() {
    use crate::query_execution::backend_execution_adapter::child_tests::{finish, fixture};
    use novarocks_workload_control::{ResultWindowClass, WorkClass, WorkRequest};

    let mut dispatcher = novarocks_query::cpu::DispatchExecutorOwner::new();
    let (control, capacity) = fixture();
    let root = control
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let scope = root.owner.scope();
    let window = capacity
        .try_acquire(&scope, ResultWindowClass::Client)
        .unwrap();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let responsibility =
        ConnectorBlockingIoResponsibility::admit(&scope, &window.retain_alias()).unwrap();
    let drops = Arc::new(AtomicUsize::new(0));
    let (entered, seen) = mpsc::sync_channel(1);
    let (_release, released) = mpsc::sync_channel(1);
    let mut input = Some(ApplyInput {
        entered,
        release: released,
        _probe: Probe(Arc::clone(&drops)),
    });
    let mut job = None;
    ConnectorOperationJob::prepare_metadata_delete_in(
        &dispatcher.executor(),
        &responsibility,
        &mut input,
        gated_apply,
        &mut job,
    )
    .unwrap();
    let mut job = job.unwrap();
    assert!(input.is_none());
    dispatcher
        .executor()
        .submitter()
        .fail_next_thread_spawn_for_test(std::io::Error::from_raw_os_error(35));
    let Poll::Ready(Err(error)) = job.poll_progress(&mut cx) else {
        panic!("unpublished dispatcher thread refusal must reach the original caller");
    };
    assert_eq!(
        error.failure_fact(),
        novarocks_query::execution_error::QueryFailureReason::ExecutorThreadSpawnFailed
            .failure_fact()
    );
    assert!(error.to_string().contains("dispatcher"));
    assert_spawn_cause(&error, 35);
    assert!(job.withdraw_unpublished());
    assert_eq!(drops.load(Ordering::Acquire), 1);
    assert!(matches!(
        seen.try_recv(),
        Err(mpsc::TryRecvError::Disconnected)
    ));
    assert!(!job.actual_exit_observed());
    assert!(!job.withdraw_unpublished());
    drop(error);
    drop(job);
    let mut input = Some(Probe(Arc::clone(&drops)));
    let mut published = None;
    ConnectorOperationJob::prepare_metadata_delete_in(
        &dispatcher.executor(),
        &responsibility,
        &mut input,
        |_| {
            assert!(
                std::thread::current()
                    .name()
                    .unwrap()
                    .starts_with("dispatcher-query-")
            );
            Some(17_usize)
        },
        &mut published,
    )
    .unwrap();
    let mut published = published.unwrap();
    let mut output = None;
    published.finish_in(&mut output).await;
    assert_eq!(output.unwrap().unwrap(), 17);
    assert!(published.actual_exit_observed());
    assert_eq!(drops.load(Ordering::Acquire), 2);
    drop(published);
    let mut input = Some(Probe(Arc::clone(&drops)));
    let mut cancelled = None;
    ConnectorOperationJob::<()>::prepare_metadata_delete_in(
        &dispatcher.executor(),
        &responsibility,
        &mut input,
        |_| panic!("cancelled input must never be published"),
        &mut cancelled,
    )
    .unwrap();
    root.owner
        .cancel(novarocks_workload_control::CancellationReason::Requested);
    let mut cancelled = cancelled.unwrap();
    let Poll::Ready(Err(error)) = cancelled.poll_progress(&mut cx) else {
        panic!("the original paid child's cancellation must stop its submission");
    };
    assert!(matches!(
        error.admission_refusal(),
        Some(WorkError::Cancelled(_))
    ));
    assert!(cancelled.withdraw_unpublished());
    assert!(!cancelled.actual_exit_observed());
    assert_eq!(drops.load(Ordering::Acquire), 3);
    drop(error);
    drop(cancelled);
    drop(responsibility);
    drop(window);
    finish(control, root);
    dispatcher
        .shutdown_until(Instant::now() + Duration::from_secs(5))
        .await
        .unwrap();
}

#[tokio::test]
async fn dropped_borrowed_wait_keeps_the_same_real_input_and_receipt() {
    let mut supervisor = ConnectorBlockingIoSupervisor::new(Handle::current());
    let (control, root, window) = super::super::tests::admitted();
    let responsibility =
        ConnectorBlockingIoResponsibility::admit(&root.owner.scope(), &window.retain_alias())
            .unwrap();
    let pin = responsibility.join_pin();
    drop(responsibility);
    let drops = Arc::new(AtomicUsize::new(0));
    let (entered, seen) = mpsc::sync_channel(1);
    let (release, released) = mpsc::sync_channel(1);
    let mut job = ConnectorOperationJob::new(
        supervisor.executor.clone(),
        vec![pin],
        ApplyInput {
            entered,
            release: released,
            _probe: Probe(Arc::clone(&drops)),
        },
        gated_apply,
    );
    let pointer = Arc::as_ptr(job.header());
    let mut output = None;
    let mut wait = Box::pin(job.finish_in(&mut output));
    use std::future::Future;
    assert!(
        wait.as_mut()
            .poll(&mut Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );
    seen.recv_timeout(Duration::from_secs(5)).unwrap();
    drop(wait);
    assert_eq!(Arc::as_ptr(job.header()), pointer);
    assert_eq!(drops.load(Ordering::Acquire), 0);
    assert!(output.is_none());
    root.owner
        .cancel(novarocks_workload_control::CancellationReason::Requested);
    root.owner.complete();
    root.business.release();
    drop(window);
    let held = control.snapshot();
    assert_eq!(held.root_responsibilities, 1);
    assert_eq!(held.result_windows.held_positions, [0, 0, 1, 0]);
    assert!(held.scopes.iter().any(|child| child.parent.is_some()
        && child.owner == novarocks_workload_control::OwnerState::Active));
    release.send(()).unwrap();
    std::future::poll_fn(|cx| job.poll_progress(cx))
        .await
        .unwrap();
    assert!(job.actual_exit_observed());
    assert!(output.is_none());
    assert_eq!(
        control.snapshot().result_windows.held_positions,
        [0, 0, 1, 0]
    );
    job.finish_in(&mut output).await;
    assert_eq!(output.take().unwrap().unwrap(), 17);
    assert!(job.actual_exited);
    assert_eq!(drops.load(Ordering::Acquire), 1);
    drop(job);
    super::super::tests::until(|| control.snapshot().scopes.is_empty());
    control.close_admission();
    assert!(control.shutdown().is_ok());
    supervisor
        .shutdown_until(Instant::now() + Duration::from_secs(5))
        .await
        .unwrap();
}
struct PanicInput {
    _drops: Probe,
    cause: Option<Probe>,
}
fn panicking_apply(input: &mut PanicInput) -> Option<()> {
    std::panic::panic_any(input.cause.take().unwrap())
}
#[tokio::test]
async fn apply_unwind_restores_the_same_input_box_and_original_opaque_cause() {
    let mut supervisor = ConnectorBlockingIoSupervisor::new(Handle::current());
    let (control, root, window) = super::super::tests::admitted();
    let responsibility =
        ConnectorBlockingIoResponsibility::admit(&root.owner.scope(), &window.retain_alias())
            .unwrap();
    let pin = responsibility.join_pin();
    drop(responsibility);
    let input_drops = Arc::new(AtomicUsize::new(0));
    let cause_drops = Arc::new(AtomicUsize::new(0));
    let mut job = ConnectorOperationJob::new(
        supervisor.executor.clone(),
        vec![pin],
        PanicInput {
            _drops: Probe(Arc::clone(&input_drops)),
            cause: Some(Probe(Arc::clone(&cause_drops))),
        },
        panicking_apply,
    );
    let call_pointer = {
        let guard = job.header().call.lock().unwrap();
        &**guard.as_ref().unwrap() as *const dyn OriginalCall<()> as *const ()
    };
    let mut output = None;
    job.finish_in(&mut output).await;
    assert!(output.as_ref().unwrap().is_err());
    assert!(job.actual_exited);
    let error = output.as_ref().unwrap().as_ref().unwrap_err();
    let health = error.health_cause();
    assert_eq!(
        Arc::as_ptr(&health) as *const (),
        Arc::as_ptr(&error.original) as *const ()
    );
    root.owner.complete();
    root.business.release();
    drop(window);
    assert_eq!(
        control.snapshot().result_windows.held_positions,
        [0, 0, 1, 0]
    );
    assert_eq!(input_drops.load(Ordering::Acquire), 0);
    assert_eq!(cause_drops.load(Ordering::Acquire), 0);
    let header = job.header.take().unwrap();
    let restored = {
        let guard = header.call.lock().unwrap();
        &**guard.as_ref().unwrap() as *const dyn OriginalCall<()> as *const ()
    };
    assert_eq!(call_pointer, restored);
    assert!(header.poisoned.load(Ordering::Acquire));
    // Explicit fixture disposition after observing the actual CPU exit. There
    // is no Work/Source completion proof inferred from this test-only Drop.
    drop(header.call.lock().unwrap().take());
    drop(header);
    drop(job);
    drop(output);
    assert_eq!(input_drops.load(Ordering::Acquire), 1);
    assert_eq!(cause_drops.load(Ordering::Acquire), 0);
    assert_eq!(
        control.snapshot().result_windows.held_positions,
        [0, 0, 1, 0]
    );
    drop(health);
    assert_eq!(cause_drops.load(Ordering::Acquire), 1);
    super::super::tests::until(|| control.snapshot().scopes.is_empty());
    control.close_admission();
    assert!(control.shutdown().is_ok());
    supervisor
        .shutdown_until(Instant::now() + Duration::from_secs(5))
        .await
        .unwrap();
}

#[test]
fn connector_children_share_their_original_window_and_refuse_foreign_windows() {
    let (first, first_root, first_window) = super::super::tests::admitted();
    let (second, second_root, second_window) = super::super::tests::admitted();
    assert!(matches!(
        ConnectorBlockingIoResponsibility::admit(
            &first_root.owner.scope(),
            &second_window.retain_alias(),
        ),
        Err(WorkError::Conflict)
    ));
    for (control, root, window) in [
        (first, first_root, first_window),
        (second, second_root, second_window),
    ] {
        root.owner.complete();
        root.business.release();
        drop(window);
        control.close_admission();
        assert!(control.shutdown().is_ok());
    }
    let control = novarocks_workload_control::WorkloadControl::try_new_counted(
        novarocks_workload_control::WorkloadConfig::default(),
    )
    .unwrap()
    .owner;

    control.mark_ready().unwrap();
    let (root, window) = control
        .root_admission()
        .try_begin_root_with_result(
            novarocks_workload_control::WorkRequest::new(
                novarocks_workload_control::WorkClass::Management,
            ),
            novarocks_workload_control::ResultWindowClass::Local,
        )
        .unwrap();
    let children: Vec<_> = (0..32)
        .map(|_| {
            ConnectorBlockingIoResponsibility::admit(&root.owner.scope(), &window.retain_alias())
                .unwrap()
        })
        .collect();
    assert_eq!(control.snapshot().scopes.len(), 33);
    drop(children);
    assert_eq!(control.snapshot().scopes.len(), 1);
    root.owner.complete();
    root.business.release();
    drop(window);
    control.close_admission();
    assert!(control.shutdown().is_ok());
}

#[tokio::test]
async fn distinct_original_jobs_do_not_overwrite_each_others_raw_failure() {
    fn fail(input: &mut Option<Probe>) -> Option<()> {
        std::panic::panic_any(input.take().unwrap());
    }
    let mut supervisor = ConnectorBlockingIoSupervisor::new(Handle::current());
    let dropped = Arc::new(AtomicUsize::new(0));
    let mut first = ConnectorOperationJob::new(
        supervisor.executor.clone(),
        Vec::new(),
        Some(Probe(Arc::clone(&dropped))),
        fail,
    );
    let mut second = ConnectorOperationJob::new(
        supervisor.executor.clone(),
        Vec::new(),
        Some(Probe(Arc::clone(&dropped))),
        fail,
    );
    let mut first_output = None;
    let mut second_output = None;
    first.finish_in(&mut first_output).await;
    second.finish_in(&mut second_output).await;
    let first_error = first_output.as_ref().unwrap().as_ref().unwrap_err();
    let second_error = second_output.as_ref().unwrap().as_ref().unwrap_err();
    assert!(!Arc::ptr_eq(&first_error.original, &second_error.original));
    for error in [first_error, second_error] {
        assert!(
            matches!(&error.original.cause, OriginalFailureCause::Preserving(cause)
            if cause.original_payload_is::<Probe>())
        );
    }
    assert_eq!(dropped.load(Ordering::Acquire), 0);
    for job in [&mut first, &mut second] {
        assert!(job.actual_exit_observed());
        let header = job.header.take().unwrap();
        drop(header.call.lock().unwrap().take());
        drop(header);
    }
    drop(first);
    drop(second);
    drop(first_output);
    assert_eq!(dropped.load(Ordering::Acquire), 1);
    drop(second_output);
    assert_eq!(dropped.load(Ordering::Acquire), 2);
    supervisor
        .shutdown_until(Instant::now() + Duration::from_secs(5))
        .await
        .unwrap();
}
