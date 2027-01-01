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

//! Original request receiving while the same Source progress Body is borrowed.
use super::fixtures::original_governor;
use super::*;
use crate::cancellation::deadlines::StatementService;
use crate::test_support::AdmittedQuery;
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_query_admission::CancellationReason;
use novarocks_resource_api::stop::StopSource;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Wake, Waker};

thread_local! {
    static PAUSE_INSPECTED_REQUEST: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

pub(super) fn pause_inspected_request() {
    let pause = PAUSE_INSPECTED_REQUEST.with(|pause| pause.borrow_mut().take());
    if let Some(pause) = pause {
        pause();
    }
}

/// Run `poll` on another thread while a progress turn inspects a request.
/// The turn resumes once `poll` returns, or after a moment when `poll` has
/// to wait for the turn.
fn poll_during_inspection<T: Send>(
    source: &MetadataIoAdmission,
    root: &StatementContext,
    cx: &mut Context<'_>,
    poll: impl FnOnce() -> T + Send,
) -> T {
    std::thread::scope(|threads| {
        let (inspecting, inspected) = std::sync::mpsc::channel();
        let (polled, wait_for_poll) = std::sync::mpsc::channel();
        let poller = threads.spawn(move || {
            inspected.recv().unwrap();
            let observed = poll();
            let _ = polled.send(());
            observed
        });
        PAUSE_INSPECTED_REQUEST.with(|pause| {
            *pause.borrow_mut() = Some(Box::new(move || {
                inspecting.send(()).unwrap();
                let _ = wait_for_poll.recv_timeout(std::time::Duration::from_millis(200));
            }));
        });
        assert!(source.poll_progress(root, cx).unwrap());
        poller.join().unwrap()
    })
}

#[derive(Default)]
struct OriginalWake(AtomicUsize);
impl Wake for OriginalWake {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn source(root: &StatementContext) -> Arc<MetadataIoAdmission> {
    let bytes = MetadataIoAdmission::body_metadata_bytes().unwrap();
    let profile = ConnectorMetadataMaintenanceIoProfile::try_new(
        std::num::NonZeroUsize::new(1).unwrap(),
        NonZeroU64::new(bytes).unwrap(),
        NonZeroU64::new(128).unwrap(),
        vec![SharedDependency::LocalHost],
    )
    .unwrap();
    MetadataIoAdmission::new(root.clone(), profile, bytes).unwrap()
}
fn route() -> SharedDependency {
    SharedDependency::Network(
        novarocks_resource_api::NetworkServiceOrigin::from_selected_url(
            &url::Url::parse("https://original-pending-source.invalid").unwrap(),
        )
        .unwrap(),
    )
}
fn context(source: &Arc<MetadataIoAdmission>) -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        std::time::Instant::now() + std::time::Duration::from_secs(10),
        StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap()
    .with_io_admission(source.clone())
}
fn ready(source: &MetadataIoAdmission, root: &StatementContext, cx: &mut Context<'_>) -> bool {
    for _ in 0..256 {
        if source.poll_progress(root, cx).unwrap() {
            return true;
        }
    }
    false
}
fn finish(
    source: Arc<MetadataIoAdmission>,
    root: AdmittedQuery,
    control: StatementService,
    cx: &mut Context<'_>,
) -> bool {
    let mut exited = false;
    for _ in 0..256 {
        if let Poll::Ready(Ok(_)) = source.poll_actual_quiescent_continuing(cx) {
            exited = true;
            break;
        }
    }
    let healthy = source.health_failure().is_none();
    drop(source);

    root.statement.settle();
    control.admission.close();
    let drained = control.results.snapshot().held_positions == [0; 4]
        && control.admission.snapshot().admitted_queries == 0;
    exited && healthy && drained
}
fn released(error: &ConnectorError) -> bool {
    use std::error::Error;
    error
        .source()
        .and_then(|source| source.downcast_ref::<novarocks_failure_types::SharedFailureCause>())
        .and_then(|cause| cause.downcast_ref::<StatementError>())
        .is_some_and(|error| *error == StatementError::Released)
}

#[test]
fn receiving_wakes_the_same_source_and_dropped_caller_never_dispatches() {
    let (control, root) = original_governor();
    let source = source(&root.statement);
    let wake = Arc::new(OriginalWake::default());
    let waker = Waker::from(Arc::clone(&wake));
    let mut cx = Context::from_waker(&waker);
    let was_ready = ready(&source, &root.statement, &mut cx);
    let context = context(&source);
    let dependency = route();
    let borrowed = loan(&source.original).unwrap();
    source.wake.register(&waker);
    let before = wake.0.load(Ordering::SeqCst);
    let (mut request, first) = std::thread::scope(|threads| {
        let context = context.clone();
        let dependency = dependency.clone();
        threads
            .spawn(move || {
                let mut request =
                    Box::pin(async move { context.admit_selected_io(dependency).await });
                let first = request
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()));
                (request, first)
            })
            .join()
            .unwrap()
    });
    let received_wake = wake.0.load(Ordering::SeqCst) > before;
    let first_pending = first.is_pending();
    let (identity, ungranted) = {
        let incoming = source.requests.lock().unwrap();
        incoming.pending.first().map_or((0, false), |cell| {
            let state = cell.original.lock().unwrap();
            (
                Arc::as_ptr(cell) as usize,
                state.full.is_none() && !state.admitted,
            )
        })
    };
    let mut polls_stayed_pending = true;
    let before_checks = wake.0.load(Ordering::SeqCst);
    if first_pending {
        for _ in 0..4 {
            source.wake.register(&waker);
            polls_stayed_pending &= request
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending();
        }
    }
    let no_check_wake = wake.0.load(Ordering::SeqCst) == before_checks;
    // Drop only the constructor borrow. The SAME Source still owns its record.
    drop(request);
    let retained = source.requests.lock().unwrap().pending.len() == 1;
    drop(borrowed);
    let phase_exited = matches!(
        source.poll_quiescent(&root.statement, &mut cx),
        Poll::Ready(Ok(()))
    );
    let (same_original, no_dispatch) = {
        let original = source.original.lock().unwrap();
        let body = original.as_ref().unwrap();
        (
            body.cells
                .iter()
                .any(|cell| Arc::as_ptr(cell) as usize == identity),
            !body.bound.contains(&dependency)
                && body.cells.iter().all(|cell| {
                    let cell = cell.original.lock().unwrap();
                    !cell.admitted
                }),
        )
    };
    drop((first, context));
    let cleaned = finish(source, root, control, &mut cx);
    assert!(cleaned && was_ready && phase_exited);
    assert!(
        received_wake,
        "actual registration wakes the original Source"
    );
    assert!(first_pending && ungranted && retained && same_original && no_dispatch);
    assert!(
        polls_stayed_pending && no_check_wake,
        "unchanged admission checks create no wake debt"
    );
}

#[test]
fn never_started_withdrawal_rejects_but_retains_the_original_pending_caller() {
    let (control, root) = original_governor();
    let source = source(&root.statement);
    let mut cx = Context::from_waker(Waker::noop());
    let borrowed = loan(&source.original).unwrap();
    let request = source.request(route()).unwrap();
    let mut permit = None;
    let first_pending = request.poll_admitted_in(&mut permit, &mut cx).is_pending();
    drop(borrowed);
    let withdrawal_waited = source.withdraw_unstarted_in().unwrap().is_none();
    let late = source.request(SharedDependency::LocalHost).err();
    let original = match request.poll_admitted_in(&mut permit, &mut cx) {
        Poll::Ready(Err(error)) => Some(error),
        _ => None,
    };
    let alias_kept_exit_pending = source
        .poll_actual_quiescent_continuing(&mut cx)
        .is_pending();
    let no_bootstrap = {
        let body = source.original.lock().unwrap();
        let body = body.as_ref().unwrap();
        !body.started && !body.first_ready
    };
    drop((request, permit));
    let withdrawal_completed = source.withdraw_unstarted_in().unwrap().is_some();
    let cleaned = finish(source, root, control, &mut cx);
    assert!(cleaned && first_pending && withdrawal_waited && alias_kept_exit_pending);
    assert!(original.as_ref().is_some_and(released) && late.as_ref().is_some_and(released));
    assert!(
        withdrawal_completed && no_bootstrap,
        "withdrawal cannot start canceled bootstrap work"
    );
}

#[test]
fn pending_request_keeps_exact_root_cancellation_until_actual_alias_exit() {
    for reason in [
        CancellationReason::Requested,
        CancellationReason::DeadlineExceeded,
    ] {
        let (control, root) = original_governor();
        let source = source(&root.statement);
        let mut cx = Context::from_waker(Waker::noop());
        let was_ready = ready(&source, &root.statement, &mut cx);
        let borrowed = loan(&source.original).unwrap();
        let request = source.request(SharedDependency::LocalHost).unwrap();
        let mut permit = None;
        let first_pending = request.poll_admitted_in(&mut permit, &mut cx).is_pending();
        drop(borrowed);
        root.statement.cancel(reason.clone());
        let mut observed = None;
        for _ in 0..256 {
            source.poll_progress(&root.statement, &mut cx).unwrap();
            if let Poll::Ready(Err(error)) = request.poll_admitted_in(&mut permit, &mut cx) {
                observed = Some(error);
                break;
            }
        }
        let same_failure = source.failure() == Some(StatementError::Cancelled(reason.clone()));
        let held_alias = source
            .poll_actual_quiescent_continuing(&mut cx)
            .is_pending();
        let no_permit = permit.is_none();
        drop((request, permit));
        let observed_exit = match source.poll_actual_quiescent_continuing(&mut cx) {
            Poll::Ready(Ok(observed)) => observed.into_ordinary_failure(),
            _ => None,
        };
        let cleaned = finish(source, root, control, &mut cx);
        assert!(cleaned && was_ready && first_pending && held_alias && no_permit);
        assert!(observed.is_some_and(|error| error.kind() == ConnectorErrorKind::Cancelled));
        assert!(same_failure && observed_exit == Some(StatementError::Cancelled(reason)));
    }
}

#[test]
fn phase_quiescence_keeps_the_same_source_open_for_the_next_original_request() {
    let (control, root) = original_governor();
    let source = source(&root.statement);
    let mut cx = Context::from_waker(Waker::noop());
    let was_ready = ready(&source, &root.statement, &mut cx);
    let phase_exited = matches!(
        source.poll_quiescent(&root.statement, &mut cx),
        Poll::Ready(Ok(()))
    );
    let borrowed = loan(&source.original).unwrap();
    let request = source.request(route()).unwrap();
    let mut permit = None;
    let first_pending = request.poll_admitted_in(&mut permit, &mut cx).is_pending();
    drop(borrowed);
    for _ in 0..256 {
        source.poll_progress(&root.statement, &mut cx).unwrap();
        if let Poll::Ready(result) = request.poll_admitted_in(&mut permit, &mut cx) {
            result.unwrap();
            break;
        }
    }
    let original_granted = permit.is_some();
    let held = source.poll_quiescent(&root.statement, &mut cx).is_pending();
    drop((permit, request));
    let next_phase_exited = matches!(
        source.poll_quiescent(&root.statement, &mut cx),
        Poll::Ready(Ok(()))
    );
    // An original journal fact, not registration or quiescence, selects the
    // existing necessary-settlement lane after original Root cancellation.
    source.publication_obligation_started();
    root.statement.cancel(CancellationReason::Requested);
    let borrowed = loan(&source.original).unwrap();
    let settlement = source.request(SharedDependency::LocalHost).unwrap();
    let mut permit = None;
    let settlement_pending = settlement
        .poll_admitted_in(&mut permit, &mut cx)
        .is_pending();
    drop(borrowed);
    for _ in 0..256 {
        source.poll_continuing(&mut cx).unwrap();
        if let Poll::Ready(result) = settlement.poll_admitted_in(&mut permit, &mut cx) {
            result.unwrap();
            break;
        }
    }
    let settlement_granted = permit.is_some();
    let settlement_held = source
        .poll_actual_quiescent_continuing(&mut cx)
        .is_pending();
    drop((settlement, permit));
    let cleaned = finish(source, root, control, &mut cx);
    assert!(cleaned && was_ready && phase_exited && first_pending && original_granted && held);
    assert!(next_phase_exited && settlement_pending && settlement_granted && settlement_held);
}

#[test]
fn withdrawn_request_exit_wakes_the_current_source_without_repeating_its_refusal() {
    let (control, root) = original_governor();
    let source = source(&root.statement);
    let prior_wake = Arc::new(OriginalWake::default());
    let prior_waker = Waker::from(Arc::clone(&prior_wake));
    let current_wake = Arc::new(OriginalWake::default());
    let current_waker = Waker::from(Arc::clone(&current_wake));
    let caller_wake = Arc::new(OriginalWake::default());
    let caller_waker = Waker::from(Arc::clone(&caller_wake));
    let mut current_cx = Context::from_waker(&current_waker);
    let mut caller_cx = Context::from_waker(&caller_waker);

    let borrowed = loan(&source.original).unwrap();
    let request = source.request(route()).unwrap();
    let mut permit = None;
    let first_pending = request
        .poll_admitted_in(&mut permit, &mut caller_cx)
        .is_pending();
    drop(borrowed);
    let withdrawal_waited = source.withdraw_unstarted_in().unwrap().is_none();
    // Same existing fixed wake header, with an earlier Source registration.
    // The real pending exit poll must replace it with its own current waker.
    source.wake.register(&prior_waker);
    let current_exit_pending = source
        .poll_actual_quiescent_continuing(&mut current_cx)
        .is_pending();
    let mut same_released = true;
    let caller_before = caller_wake.0.load(Ordering::SeqCst);
    for _ in 0..4 {
        // This is the reusable poll_admitted_in API, not a completed Future.
        same_released &= matches!(
            request.poll_admitted_in(&mut permit, &mut caller_cx),
            Poll::Ready(Err(ref error)) if released(error)
        );
        let _ = source.poll_actual_quiescent_continuing(&mut current_cx);
    }
    let unchanged_refusal_is_quiet = caller_wake.0.load(Ordering::SeqCst) == caller_before;
    let current_before_exit = current_wake.0.load(Ordering::SeqCst);
    let prior_before_exit = prior_wake.0.load(Ordering::SeqCst);
    drop((request, permit));
    // Capture notification BEFORE any later cleanup poll can rescue it.
    let actual_exit_woke_current = current_wake.0.load(Ordering::SeqCst) > current_before_exit;
    let stale_source_was_not_woken = prior_wake.0.load(Ordering::SeqCst) == prior_before_exit;
    let cleaned = finish(source, root, control, &mut current_cx);
    assert!(cleaned && first_pending && withdrawal_waited && current_exit_pending && same_released);
    assert!(
        actual_exit_woke_current && stale_source_was_not_woken,
        "the original request alias exits before notifying the current Source"
    );
    assert!(
        unchanged_refusal_is_quiet,
        "unchanged Released observations cannot self-wake"
    );
}

#[test]
fn every_scan_waiting_for_the_loaned_body_is_woken_by_its_return() {
    let (control, root) = original_governor();
    let source = source(&root.statement);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(ready(&source, &root.statement, &mut cx));
    let context = context(&source);
    let scans = [(); 2].map(|()| Arc::new(OriginalWake::default()));
    let open = |scan: &Arc<OriginalWake>| {
        let waker = Waker::from(Arc::clone(scan));
        source
            .poll_split_preparation_scope(&context, &mut Context::from_waker(&waker))
            .is_ready()
    };
    let borrowed = source.loan_body().unwrap();
    assert_eq!(scans.each_ref().map(open), [false; 2]);
    drop(borrowed);
    assert_eq!(
        scans.each_ref().map(|scan| scan.0.load(Ordering::SeqCst)),
        [1; 2]
    );
    assert_eq!(scans.each_ref().map(open), [true; 2]);
    drop(context);
    assert!(finish(source, root, control, &mut cx));
}

#[test]
fn a_poll_during_a_progress_turn_sees_the_admission() {
    let (control, root) = original_governor();
    let source = source(&root.statement);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(ready(&source, &root.statement, &mut cx));
    let request = source.request(route()).unwrap();
    // This turn admits the request. The next one has nothing to change, so
    // it owes no wake to a caller that arrives while it looks.
    assert!(source.poll_progress(&root.statement, &mut cx).unwrap());
    let mut permit = None;
    let admitted = poll_during_inspection(&source, &root.statement, &mut cx, || {
        request.poll_admitted_in(&mut permit, &mut Context::from_waker(Waker::noop()))
    });
    assert!(matches!(admitted, Poll::Ready(Ok(()))));
    drop((request, permit));
    assert!(finish(source, root, control, &mut cx));
}

#[test]
fn a_route_added_during_a_progress_turn_is_admitted_by_the_next() {
    let (control, root) = original_governor();
    let source = source(&root.statement);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(ready(&source, &root.statement, &mut cx));
    let request = source.request(SharedDependency::LocalHost).unwrap();
    assert!(source.poll_progress(&root.statement, &mut cx).unwrap());
    let mut permit = None;
    assert!(request.poll_admitted_in(&mut permit, &mut cx).is_ready());
    let permit = permit.unwrap();
    let dependency = route();
    // Two readers of one admitted phase need the same new route.
    let readers = [(); 2].map(|()| Arc::new(OriginalWake::default()));
    let wakers = readers
        .each_ref()
        .map(|reader| Waker::from(Arc::clone(reader)));
    let mut added = wakers
        .each_ref()
        .map(|_| Box::pin(permit.include_dependency(&dependency)));
    let pending = poll_during_inspection(&source, &root.statement, &mut cx, || {
        std::array::from_fn::<_, 2, _>(|reader| {
            added[reader]
                .as_mut()
                .poll(&mut Context::from_waker(&wakers[reader]))
                .is_pending()
        })
    });
    assert_eq!(pending, [true; 2]);
    assert!(source.poll_progress(&root.statement, &mut cx).unwrap());
    assert!(
        readers
            .iter()
            .all(|reader| reader.0.load(Ordering::SeqCst) > 0)
    );
    for (added, waker) in added.iter_mut().zip(&wakers) {
        let result = added.as_mut().poll(&mut Context::from_waker(waker));
        assert!(matches!(result, Poll::Ready(Ok(()))));
    }
    drop(added);
    drop((request, permit));
    assert!(finish(source, root, control, &mut cx));
}

#[test]
fn every_waiter_learns_that_the_source_is_ready() {
    let (control, root) = original_governor();
    let source = source(&root.statement);
    let driver = Waker::from(Arc::new(OriginalWake::default()));
    let mut cx = Context::from_waker(&driver);
    let waiters = [(); 2].map(|()| Arc::new(OriginalWake::default()));
    let poll = |waiter: &Arc<OriginalWake>| {
        let waker = Waker::from(Arc::clone(waiter));
        source
            .poll_read_source_ready(&mut Context::from_waker(&waker))
            .is_ready()
    };
    assert_eq!(waiters.each_ref().map(poll), [false; 2]);
    assert!(ready(&source, &root.statement, &mut cx));
    assert!(
        waiters
            .iter()
            .all(|waiter| waiter.0.load(Ordering::SeqCst) > 0)
    );
    assert_eq!(waiters.each_ref().map(poll), [true; 2]);
    assert!(finish(source, root, control, &mut cx));
}
