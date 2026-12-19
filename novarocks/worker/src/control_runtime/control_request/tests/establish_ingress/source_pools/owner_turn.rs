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
use crate::control_runtime::process_control::ControlRequestAdvanceError;

fn advance_until(
    f: &mut Fixture,
    handles: &EstablishExecutorHandles,
    mut done: impl FnMut(&Fixture) -> bool,
) -> RequestIoProgress {
    let deadline = Instant::now() + WATCHDOG;
    let mut total = RequestIoProgress::default();
    loop {
        let version = f.runtime.change_version();
        let progress = f.root.advance_ready_requests(handles, None, 8).unwrap();
        total.visited += progress.visited;
        total.dispatched += progress.dispatched;
        total.submitted += progress.submitted;
        total.retired += progress.retired;
        if done(f) {
            return total;
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(
            !remaining.is_zero(),
            "original R owner turn watchdog expired"
        );
        f.runtime.wait_after_timeout(version, remaining);
    }
}

#[test]
fn original_ready_turn_submits_getter_return_and_disposes_rejected_source_before_retirement() {
    let mut f = fixture();
    let mut foreign = fixture();
    let pools = SourcePoolGuard::start(&mut f);
    let foreign_pools = SourcePoolGuard::start(&mut foreign);
    let handles = pools.handles.as_ref().unwrap().clone();
    let (raw, getters, drops) = request(&f, None, None, false);
    let (input, mut external) = admit(&mut f);
    let job = f
        .root
        .begin_establish_ingress(input, raw, PayloadId(1))
        .unwrap();
    f.root
        .stage_establish_getter(input, job)
        .unwrap_or_else(|(error, _original)| panic!("original R staging refused: {error:?}"));
    let fees = tests::original_fees(&f);
    let wrong_owner = matches!(
        f.root
            .advance_ready_requests(foreign_pools.handles.as_ref().unwrap(), None, 8),
        Err(ControlRequestAdvanceError::WrongOwner)
    );
    let untouched = tests::original_fees(&f) == fees && getters.load(Ordering::SeqCst) == 0;
    let submitted = advance_until(&mut f, &handles, |f| {
        f.root.resources().requests[&input].submitted
    });
    // The owner consumed the actual return and filled the original input; no
    // test-side call to take_establish_ingress or submit_request is involved.
    f.runtime.poll_one(Tick(100_000_000_001)).unwrap();
    f.root.index_control_effects(64).unwrap();
    let reply = f.next_control_body();
    f.root.publish_request_reply(reply).unwrap();
    let delivery = external.try_take().unwrap();
    let timed_out = delivery.body()
        == &DirectoryDecision::Reply(ControlReplyBody::Verdict(RequestResult::Outcome(
            OperationOutcome::OperationTimedOut,
        )));
    let held_for_delivery = f
        .root
        .advance_ready_requests(&handles, None, 8)
        .unwrap()
        .retired
        == 0
        && f.root.request_ready().registered() as u64 == 1;
    drop(delivery);
    drop(external);
    let retired = advance_until(&mut f, &handles, |f| f.root.resources().requests.is_empty());
    drop(handles);
    pools.finish();
    foreign_pools.finish();
    let fees_zero = f.root.request_ready().registered() as u64 == 0;
    f.finish();
    foreign.finish();
    assert!(wrong_owner && untouched && timed_out && held_for_delivery && fees_zero);
    assert_eq!(submitted.submitted, 1);
    assert_eq!(retired.retired, 1);
    assert_eq!(getters.load(Ordering::SeqCst), 3);
    assert_eq!(drops.load(Ordering::SeqCst), 4);
}

#[test]
fn a_self_requeued_lower_request_does_not_starve_another_ready_original() {
    let mut f = fixture();
    let (first, external1) = f
        .root
        .admit_request(
            ActorId::new(2).unwrap(),
            operation(),
            MonotonicInstant::from_origin(Duration::from_secs(100)),
        )
        .unwrap();
    let (second, external2) = f
        .root
        .admit_request(
            ActorId::new(2).unwrap(),
            operation(),
            MonotonicInstant::from_origin(Duration::from_secs(100)),
        )
        .unwrap();
    f.root.resources().requests[&first].note_progress();
    f.root.resources().requests[&second].note_progress();
    let first_ready = f.root.request_ready().next_ready();
    f.root.resources().requests[&first].note_progress();
    let next_ready = f.root.request_ready().next_ready();
    drop(external1);
    drop(external2);
    assert!(
        f.root
            .begin_unsubmitted_withdrawal(first)
            .unwrap()
            .is_none()
    );
    assert!(
        f.root
            .begin_unsubmitted_withdrawal(second)
            .unwrap()
            .is_none()
    );
    let retired = f.root.reap_ready_requests(16).unwrap();
    f.finish();
    assert_eq!(first_ready, Some(first));
    assert_eq!(next_ready, Some(second));
    assert_eq!(retired, 2);
}

#[test]
fn original_ready_turn_publishes_getter_panic_failure_without_claiming_raw_exit() {
    let mut f = fixture();
    let pools = SourcePoolGuard::start(&mut f);
    let handles = pools.handles().clone();
    let (raw, getters, drops) = owner_failure::symbolic_panicking_source(&f, None);
    let (input, mut external) = admit(&mut f);
    let job = f
        .root
        .begin_establish_ingress(input, raw, PayloadId(1))
        .unwrap();
    f.root
        .stage_establish_getter(input, job)
        .unwrap_or_else(|(error, _original)| {
            panic!("original panic getter stage refused: {error:?}")
        });
    let submitted = advance_until(&mut f, &handles, |f| {
        f.root.resources().requests[&input].submitted
    });
    let raw_still_owned =
        drops.load(Ordering::SeqCst) == 0 && f.root.request_ready().registered() as u64 == 1;
    f.runtime.poll_one(Tick(1)).unwrap();
    f.root.index_control_effects(8).unwrap();
    let reply = f.root.take_control_effect(8).unwrap().unwrap();
    let same_input = reply.input == input;
    f.root.publish_request_reply(reply).unwrap();
    let delivery = external.try_take().unwrap();
    let failed = delivery.body()
        == &DirectoryDecision::Reply(ControlReplyBody::Verdict(RequestResult::Outcome(
            OperationOutcome::OwnerFailed,
        )));
    drop(delivery);
    drop(external);
    let completed = advance_until(&mut f, &handles, |f| f.root.resources().requests.is_empty());
    drop(handles);
    pools.finish();
    f.finish();
    assert!(same_input && failed && raw_still_owned);
    assert_eq!(submitted.submitted, 1);
    assert_eq!(completed.retired, 1);
    assert_eq!(getters.load(Ordering::SeqCst), 1);
    assert_eq!(drops.load(Ordering::SeqCst), 4);
}

#[test]
fn a_cancelled_original_return_keeps_authority_for_actual_withdrawal_and_cleanup() {
    let mut f = fixture();
    let pools = SourcePoolGuard::start(&mut f);
    let handles = pools.handles().clone();
    let (raw, getters, drops) = request(&f, None, None, false);
    let (input, external) = admit(&mut f);
    let job = f
        .root
        .begin_establish_ingress(input, raw, PayloadId(1))
        .unwrap();
    job.cancel_before_start();
    let observed = matches!(f.root.advance_ready_requests(&handles, None, 8),
        Err(ControlRequestAdvanceError::Request { input: actual, error: RequestIoError::Observed(EstablishIngressOutcome::CancelledBeforeStart) }) if actual == input);
    let cached = matches!(
        f.root.resources().requests[&input].ingress_outcome,
        Some(EstablishIngressOutcome::CancelledBeforeStart)
    );
    let disposal = f.root.begin_unsubmitted_withdrawal(input).unwrap().unwrap();
    f.root
        .stage_establish_disposal(input, disposal)
        .unwrap_or_else(|(error, _original)| {
            panic!("actual cancelled source staging refused: {error:?}")
        });
    drop(external);
    let completed = advance_until(&mut f, &handles, |f| f.root.resources().requests.is_empty());
    drop(handles);
    pools.finish();
    f.finish();
    assert!(observed && cached);
    assert_eq!(completed.retired, 1);
    assert_eq!(getters.load(Ordering::SeqCst), 0);
    assert_eq!(drops.load(Ordering::SeqCst), 4);
}

#[test]
fn full_cleanup_executor_parks_and_retries_the_same_original_disposal() {
    let extra = ESTABLISH_REQUEST_STORAGE
        .checked_sub(CONTROL_REQUEST_STORAGE)
        .unwrap();
    let mut f = Fixture::with_control_storage(
        2,
        2,
        AdmissionStorage {
            loading: Default::default(),
            accepted: Default::default(),
            node_execution: Default::default(),
        },
        extra.checked_add(extra).unwrap().resources().unwrap(),
    );
    let pools = SourcePoolGuard::start(&mut f);
    let gate = Gate::new();
    let mut jobs = Vec::new();
    for ordinal in 1..=2 {
        let held = (ordinal == 1).then(|| gate.clone());
        let (raw, getters, drops) = request(&f, None, held, false);
        let (input, external) = admit(&mut f);
        f.root
            .begin_establish_ingress(input, raw, PayloadId(ordinal))
            .unwrap()
            .cancel_before_start();
        assert!(matches!(
            f.root.take_establish_ingress(input).unwrap(),
            Some(EstablishIngressOutcome::CancelledBeforeStart)
        ));
        let job = f.root.begin_unsubmitted_withdrawal(input).unwrap().unwrap();
        f.root
            .stage_establish_disposal(input, job)
            .unwrap_or_else(|(error, _)| panic!("{error:?}"));
        drop(external);
        jobs.push((input, getters, drops));
    }
    let handles = pools.handles();
    // One physical cleanup worker. Keep both originals in the Root until
    // their actual exits, even when the second handoff returns Full.
    let first = f.root.advance_ready_requests(handles, None, 1).unwrap();
    assert_eq!(first.dispatched, 1);
    gate.entered.wait();
    let second = f.root.advance_ready_requests(handles, None, 8);
    let held = f.root.resources().requests[&jobs[1].0]
        .pending_disposal
        .is_some()
        && jobs[1].2.load(Ordering::SeqCst) == 0;
    use crate::control_runtime::request_ready::handoff::Source;
    let blocked = f.root.request_ready().blocked(Source::HeaderCleanup);
    gate.resume.wait();
    assert!(blocked);
    assert_eq!(second.unwrap().dispatched, 0);
    assert!(held);
    let completed = advance_until(&mut f, handles, |f| f.root.resources().requests.is_empty());
    assert_eq!(completed.dispatched, 1);
    assert_eq!(completed.retired, 2);
    assert!(!f.root.request_ready().blocked(Source::HeaderCleanup));
    for (_, getters, drops) in jobs {
        assert_eq!(getters.load(Ordering::SeqCst), 0);
        assert_eq!(drops.load(Ordering::SeqCst), 4);
    }
    pools.finish();
    f.finish();
}

#[test]
fn early_capacity_wake_and_sibling_handoffs_keep_each_original_wait() {
    use crate::control_runtime::request_ready::{PendingJob, handoff::Source};
    use novarocks_control_runtime_core::fair_queue::FairQueueError;
    let mut f = fixture();
    let (input, external) = f
        .root
        .admit_request(
            ActorId::new(2).unwrap(),
            operation(),
            MonotonicInstant::from_origin(Duration::from_secs(100)),
        )
        .unwrap();
    let ready = f.root.request_ready().clone();
    let slot = external.endpoint.external.slot().clone();
    let before = ready.source_capacity_revision();
    ready.source_capacity_waker().wake();
    let full = HostSubmitError::Queue(FairQueueError::Full);
    ready
        .park_capacity(
            &slot,
            before,
            PendingJob::Getter,
            Some(Source::HeaderRead),
            full,
        )
        .unwrap();
    assert_eq!(ready.next_ready(), Some(input));
    for job in [PendingJob::Notification, PendingJob::Disposal] {
        ready
            .park_capacity(
                &slot,
                ready.source_capacity_revision(),
                job,
                Some(Source::HeaderCleanup),
                full,
            )
            .unwrap();
    }
    ready
        .clear_capacity_wait(&slot, PendingJob::Notification)
        .unwrap();
    assert!(ready.blocked(Source::HeaderCleanup));
    assert!(ready.blocked(Source::HeaderRead));
    ready
        .clear_capacity_wait(&slot, PendingJob::Disposal)
        .unwrap();
    assert!(!ready.blocked(Source::HeaderCleanup));
    for error in [
        HostSubmitError::Queue(FairQueueError::DuplicateWork),
        HostSubmitError::Closed,
        HostSubmitError::WorkerFailed,
    ] {
        ready
            .park_capacity(
                &slot,
                ready.source_capacity_revision(),
                PendingJob::Getter,
                Some(Source::HeaderRead),
                error,
            )
            .unwrap();
        assert!(!ready.blocked(Source::HeaderRead));
    }
    ready
        .clear_capacity_wait(&slot, PendingJob::Getter)
        .unwrap();
    drop(slot);
    drop(external);
    assert!(
        f.root
            .begin_unsubmitted_withdrawal(input)
            .unwrap()
            .is_none()
    );
    assert_eq!(f.root.reap_ready_requests(16).unwrap(), 1);
    f.finish();
}
