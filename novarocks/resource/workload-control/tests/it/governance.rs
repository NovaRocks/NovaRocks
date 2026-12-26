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

use super::fixtures::{config, key, resources, root};
use novarocks_workload_control::*;
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll, Waker},
    time::Duration,
};
use tokio::time::{Instant, advance};

fn poll<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    Pin::new(future).poll(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn configuration_rejects_invalid_bounds_without_an_extra_queue_limit() {
    let mut invalid = config();
    invalid.query_concurrency_limit = 0;
    assert!(matches!(
        WorkloadControl::try_new_split(invalid, resources()),
        Err(WorkError::InvalidConfig(_))
    ));
    // Entries are allocated as they arrive; this configured queue limit does
    // not imply preallocation or another policy ceiling.
    for waiting_limit in [1_000_001, i32::MAX as usize] {
        let mut configured = config();
        configured.waiting_limit = waiting_limit;
        assert_eq!(configured.validate(), Ok(()));
    }
    for bad in [0, i32::MAX as usize + 1] {
        let mut invalid = config();
        invalid.waiting_limit = bad;
        assert!(invalid.validate().is_err());
    }
    for invalid in [
        ResourceConfig {
            total_bytes: 0,
            control_bytes: 1,
            per_scope_bytes: 1,
        },
        ResourceConfig {
            total_bytes: 10,
            control_bytes: 10,
            per_scope_bytes: 10,
        },
        ResourceConfig {
            total_bytes: u64::MAX,
            control_bytes: 1,
            per_scope_bytes: 1,
        },
        ResourceConfig {
            total_bytes: 10,
            control_bytes: 1,
            per_scope_bytes: 11,
        },
    ] {
        assert!(invalid.validate().is_err());
    }
}

#[test]
fn running_work_preserves_last_known_usage_and_exact_identity() {
    let limits = config();
    let control = WorkloadControl::try_new_split(limits, resources())
        .unwrap()
        .owner;
    let work = root(&control, WorkClass::Query);
    let scope = work.owner.scope();
    let running = scope
        .register_obligation(key(1), ObligationKind::RunningWork)
        .unwrap();
    let duplicate = scope
        .register_obligation(key(1), ObligationKind::RunningWork)
        .unwrap();
    assert_eq!(control.snapshot().obligations, 1);
    running.observe_usage(10_000).unwrap();
    duplicate.mark_current_unknown().unwrap();
    let snapshot = control.snapshot();
    let record = &snapshot.scopes[0].obligations[0];
    assert_eq!(record.key, key(1));
    assert_eq!(record.kind, ObligationKind::RunningWork);
    let usage = record.usage.as_ref().unwrap();
    assert_eq!(usage.last_known_bytes, 10_000);
    assert!(usage.current_unknown);
    assert_eq!(control.resources().unwrap().snapshot().held_bytes(), 0);

    let unknown1 = scope
        .register_obligation(key(2), ObligationKind::RunningWork)
        .unwrap();
    let unknown2 = scope
        .register_obligation(key(3), ObligationKind::RunningWork)
        .unwrap();
    let second = scope
        .register_obligation(key(5), ObligationKind::RunningWork)
        .expect("track concurrent running work");
    let snapshot = control.snapshot();
    assert_eq!(snapshot.obligations, 4);
    let same_create = scope
        .register_obligation(key(2), ObligationKind::RunningWork)
        .expect("the same record needs no new capacity");
    assert!(running.resolve());
    assert!(!duplicate.resolve());
    assert!(unknown1.resolve());
    assert!(!same_create.resolve());
    let snapshot = control.snapshot();
    assert_eq!(snapshot.obligations, 2);
    assert_eq!(snapshot.obligation_endings.settled_with_evidence, 2);
    assert!(second.resolve());
    work.owner.complete();
    work.business.release();
    assert_eq!(control.snapshot().root_responsibilities, 1);
    assert!(unknown2.resolve());
    let snapshot = control.snapshot();
    assert_eq!(snapshot.root_responsibilities, 0);
    assert_eq!(snapshot.obligations, 0);
    assert_eq!(snapshot.obligation_endings.settled_with_evidence, 4);
    assert_eq!(snapshot.obligation_endings.tracking_ended_remote_unknown, 0);
}

#[test]
fn ending_remote_tracking_never_claims_actual_stop() {
    let limits = config();
    let control = WorkloadControl::try_new_split(limits, resources())
        .unwrap()
        .owner;
    let first = root(&control, WorkClass::Query);
    let first_scope = first.owner.scope();
    let unknown = first_scope
        .register_obligation(key(31), ObligationKind::RunningWork)
        .unwrap();
    let second = root(&control, WorkClass::Query);
    let second_scope = second.owner.scope();

    assert!(unknown.end_remote_tracking_unknown());
    assert!(!unknown.resolve());
    let snapshot = control.snapshot();
    assert_eq!(snapshot.obligations, 0);
    assert_eq!(snapshot.obligation_endings.settled_with_evidence, 0);
    assert_eq!(snapshot.obligation_endings.tracking_ended_remote_unknown, 1);
    let next = second_scope
        .register_obligation(key(32), ObligationKind::RunningWork)
        .expect("independently track another root");
    let running = first_scope
        .register_obligation(key(33), ObligationKind::RunningWork)
        .unwrap();
    assert!(running.end_remote_tracking_unknown());
    assert!(!running.resolve());
    let snapshot = control.snapshot();
    assert_eq!(snapshot.obligations, 1);
    assert_eq!(snapshot.obligation_endings.settled_with_evidence, 0);
    assert_eq!(snapshot.obligation_endings.tracking_ended_remote_unknown, 2);
    let follow_up = second_scope
        .register_obligation(key(34), ObligationKind::RunningWork)
        .expect("register another operation");
    assert!(next.resolve());
    assert!(!next.end_remote_tracking_unknown());
    assert!(follow_up.resolve());
    first.owner.complete();
    first.business.release();
    second.owner.complete();
    second.business.release();
    let snapshot = control.snapshot();
    assert_eq!(snapshot.root_responsibilities, 0);
    assert_eq!(snapshot.obligations, 0);
    assert_eq!(snapshot.obligation_endings.settled_with_evidence, 2);
    assert_eq!(snapshot.obligation_endings.tracking_ended_remote_unknown, 2);
}

fn pending_query(control: &WorkloadControl) -> PendingQueryRoot {
    control
        .begin_query_root(WorkRequest::new(WorkClass::Query))
        .unwrap()
}
#[tokio::test]
async fn query_concurrency_stays_held_after_preparation_and_wakes_the_next_query() {
    let mut limits = config();
    limits.query_concurrency_limit = 1;
    let control = WorkloadControl::try_new_split(limits, resources())
        .unwrap()
        .owner;
    control.mark_ready().unwrap();

    let first = pending_query(&control);
    let first_scope = first.owner.scope();
    let first_permit = first_scope.admit_query().unwrap().await.unwrap();
    assert_eq!(control.snapshot().admitted_queries, 1);

    let second = pending_query(&control);
    let second_scope = second.owner.scope();
    let mut second_wait = Box::pin(second_scope.admit_query().unwrap());
    assert!(poll(&mut second_wait).is_pending());
    assert_eq!(control.snapshot().admission_records, 1);

    // Completing preparation is represented by the absence of a stage permit;
    // the query slot remains with the logical query until its terminal owner
    // releases it.
    drop(first_permit);
    let second_permit = second_wait.await.unwrap();
    assert_eq!(control.snapshot().admitted_queries, 1);
    assert_eq!(control.snapshot().admission_records, 0);

    first.owner.complete();
    second.owner.complete();
    drop(second_permit);
    assert_eq!(control.snapshot().root_responsibilities, 0);
}

#[tokio::test]
async fn compute_background_roots_share_the_warehouse_query_queue() {
    let mut limits = config();
    limits.query_concurrency_limit = 1;
    let control = WorkloadControl::try_new_split(limits, resources())
        .unwrap()
        .owner;
    control.mark_ready().unwrap();

    let foreground = pending_query(&control);
    let foreground_permit = foreground
        .owner
        .scope()
        .admit_query()
        .unwrap()
        .await
        .unwrap();
    let refresh = control
        .begin_warehouse_root(WorkRequest::new(WorkClass::MaterializedView))
        .unwrap();
    let mut refresh_admission = Box::pin(refresh.owner.scope().admit_query().unwrap());
    assert!(poll(&mut refresh_admission).is_pending());

    drop(foreground_permit);
    let refresh_permit = refresh_admission.await.unwrap();
    assert_eq!(control.snapshot().admitted_queries, 1);
    drop(refresh_permit);
    foreground.owner.complete();
    refresh.owner.complete();
    assert_eq!(control.snapshot().admitted_queries, 0);
}

#[tokio::test]
async fn cancelled_queued_query_never_consumes_concurrency_or_leaks_its_root() {
    let mut limits = config();
    limits.query_concurrency_limit = 1;
    let control = WorkloadControl::try_new_split(limits, resources())
        .unwrap()
        .owner;
    control.mark_ready().unwrap();

    let first = pending_query(&control);
    let first_permit = first.owner.scope().admit_query().unwrap().await.unwrap();
    let second = pending_query(&control);
    let mut second_wait = Box::pin(second.owner.scope().admit_query().unwrap());
    assert!(poll(&mut second_wait).is_pending());

    second.owner.cancel(CancellationReason::Requested);
    assert!(matches!(second_wait.await, Err(WorkError::Cancelled(_))));
    assert_eq!(control.snapshot().admitted_queries, 1);
    assert_eq!(control.snapshot().admission_records, 0);

    second.owner.complete_after_terminal_cancel_settled();
    first.owner.complete();
    drop(first_permit);
    assert_eq!(control.snapshot().root_responsibilities, 0);
}

fn statement_control(running: usize, waiting: usize) -> WorkloadControl {
    let control = WorkloadControl::try_new_counted(WorkloadConfig {
        query_concurrency_limit: running,
        waiting_limit: waiting,
    })
    .unwrap()
    .owner;
    control.mark_ready().unwrap();
    control
}

#[tokio::test(start_paused = true)]
async fn only_live_waiters_take_queue_space_and_their_elapsed_time_freezes() {
    let control = statement_control(1, 1);
    let first = pending_query(&control);
    let second = pending_query(&control);
    let refused = pending_query(&control);
    let replacement = pending_query(&control);
    let first_scope = first.owner.scope();
    let second_scope = second.owner.scope();
    assert!(second_scope.statement_admission().is_none());
    let grant = first_scope.admit_statement(ResourceGroup::Global).unwrap();
    assert_eq!(control.snapshot().queued_queries, 0);
    assert_eq!(first_scope.statement_admission().unwrap().queued_at(), None);
    // Even an unreceived grant occupies a running place, not a queue place.
    advance(Duration::from_secs(7)).await;
    let queued = second_scope.admit_statement(ResourceGroup::Global).unwrap();
    let history = second_scope.statement_admission().unwrap();
    assert_eq!(history.group().as_str(), "global");
    assert_eq!(history.queued_at(), Some(Instant::now()));
    assert_eq!(history.dequeued_at(), None);
    assert_eq!(control.snapshot().queued_queries, 1);
    let third_scope = refused.owner.scope();
    assert!(matches!(
        third_scope.admit_query(),
        Err(WorkError::QueryQueueFull(ResourceGroup::Global))
    ));
    let refusal = third_scope.statement_admission().unwrap();
    assert_eq!(refusal.group(), ResourceGroup::Global);
    assert_eq!(refusal.queued_at(), None);
    assert_eq!(refusal.granted_at(), None);
    assert_eq!(control.snapshot().queued_queries, 1);
    advance(Duration::from_secs(31)).await;
    let grant = grant.await.unwrap();
    assert_eq!(
        history.wait_duration(Instant::now()),
        Duration::from_secs(31)
    );
    assert_eq!(control.deadline_expiry_handle().next_deadline(), None);
    second.owner.cancel(CancellationReason::Requested);
    assert_eq!(control.snapshot().queued_queries, 0);
    let next = replacement.owner.scope().admit_query().unwrap();
    assert_eq!(control.snapshot().queued_queries, 1);
    grant.release();
    assert_eq!(control.snapshot().queued_queries, 0);
    let next = next.await.unwrap();
    assert!(next.is_for_scope(&replacement.owner.scope()));
    assert!(matches!(
        queued.await,
        Err(WorkError::Cancelled(CancellationReason::Requested))
    ));
    drop(next);
    first.owner.complete();
    refused.owner.complete();
    replacement.owner.complete();
    second.owner.complete_after_terminal_cancel_settled();
    advance(Duration::from_secs(20)).await;
    assert_eq!(
        history.wait_duration(Instant::now()),
        Duration::from_secs(31)
    );
    assert_eq!(history.granted_at(), None);
    assert_eq!(control.snapshot().root_responsibilities, 0);
}

#[tokio::test(start_paused = true)]
async fn fifo_grants_before_waking_even_when_receipt_is_delayed_or_withdrawn() {
    let control = statement_control(1, 3);
    let first = pending_query(&control);
    let grant = first.owner.scope().admit_query().unwrap().await.unwrap();
    // Registration order and polling order are both different from enqueue.
    let fourth = pending_query(&control);
    let third = pending_query(&control);
    let second = pending_query(&control);
    let late = pending_query(&control);
    let second_wait = second.owner.scope().admit_query().unwrap();
    let observation = second.owner.scope().statement_admission().unwrap();
    let third_wait = third.owner.scope().admit_query().unwrap();
    let mut fourth_wait = fourth.owner.scope().admit_query().unwrap();
    assert!(poll(&mut fourth_wait).is_pending());
    advance(Duration::from_secs(45)).await;
    grant.release();
    assert_eq!(observation.granted_at(), Some(Instant::now()));
    assert_eq!(control.snapshot().queued_queries, 2);
    assert_eq!(control.snapshot().admitted_queries, 1);
    let mut late_wait = late.owner.scope().admit_query().unwrap();
    assert!(poll(&mut late_wait).is_pending());
    assert!(observation.released_at().is_none());
    drop(second_wait);
    assert_eq!(observation.released_at(), Some(Instant::now()));
    assert!(poll(&mut fourth_wait).is_pending());
    let third_grant = third_wait.await.unwrap();
    assert!(third_grant.is_for_scope(&third.owner.scope()));
    drop(fourth_wait);
    third_grant.release();
    let last = late_wait.await.unwrap();
    assert!(last.is_for_scope(&late.owner.scope()));
    last.release();
    for root in [first, second, third, fourth, late] {
        root.owner.complete();
    }
    advance(Duration::from_secs(5)).await;
    assert_eq!(
        observation.wait_duration(Instant::now()),
        Duration::from_secs(45)
    );
    assert_eq!(control.snapshot().root_responsibilities, 0);
}

#[tokio::test(start_paused = true)]
async fn original_statement_releases_before_the_claim_or_the_window_is_returned() {
    for class in [None, Some(ResultWindowClass::Client)] {
        for claimed in [false, true] {
            let control = statement_control(1, 2);
            let first = pending_query(&control);
            let second = pending_query(&control);
            let place = std::sync::Arc::new(StatementPlace::default());
            let mut claim = place
                .queue(
                    &first.owner.scope(),
                    StatementScheduling::GLOBAL_DEFAULT,
                    class,
                )
                .unwrap();
            let mut waiting = second.owner.scope().admit_query().unwrap();
            let history = first.owner.scope().statement_admission().unwrap();
            assert!(history.granted_at().is_some());
            assert!(poll(&mut waiting).is_pending());
            let retained = if claimed {
                let window = (&mut claim).await.unwrap();
                assert_eq!(window.is_some(), class.is_some());
                assert!(place.holds(&first.owner.scope()));
                window
            } else {
                None
            };
            assert!(place.settle());
            let successor = waiting.await.unwrap();
            assert!(!place.holds(&first.owner.scope()));
            assert!(history.released_at().is_some());
            assert!(!place.settle());
            if !claimed {
                assert!(matches!(claim.await, Err(WorkError::Released)));
            }
            drop(retained);
            assert_eq!(control.snapshot().admitted_queries, 1);
            successor.release();
            first.owner.complete();
            second.owner.complete();
            assert_eq!(control.snapshot().root_responsibilities, 0);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn settlement_prevents_late_submission_and_withdraws_a_waiter_without_polling() {
    let control = statement_control(1, 1);
    let first = pending_query(&control);
    let grant = first.owner.scope().admit_query().unwrap().await.unwrap();
    let second = pending_query(&control);
    let place = std::sync::Arc::new(StatementPlace::default());
    let pending = place
        .queue(
            &second.owner.scope(),
            StatementScheduling::GLOBAL_DEFAULT,
            None,
        )
        .unwrap();
    assert_eq!(control.snapshot().queued_queries, 1);
    assert!(!place.settle());
    assert_eq!(control.snapshot().queued_queries, 0);
    assert!(matches!(pending.await, Err(WorkError::Released)));
    grant.release();
    assert!(matches!(
        place.queue(
            &second.owner.scope(),
            StatementScheduling::GLOBAL_DEFAULT,
            None
        ),
        Err(WorkError::Released)
    ));
    assert_eq!(control.snapshot().admitted_queries, 0);
    first.owner.complete();
    second.owner.complete();
}

#[tokio::test(start_paused = true)]
async fn original_deadline_frees_the_waiting_place_without_a_client_poll() {
    let control = statement_control(1, 1);
    let first = pending_query(&control);
    let grant = first.owner.scope().admit_query().unwrap().await.unwrap();
    let second = control
        .begin_query_root(WorkRequest {
            class: WorkClass::Query,
            deadline: Some(Instant::now() + Duration::from_secs(5)),
        })
        .unwrap();
    let expired = second.owner.scope().admit_query().unwrap();
    let history = second.owner.scope().statement_admission().unwrap();
    let next = pending_query(&control);
    advance(Duration::from_secs(5)).await;
    control.deadline_expiry_handle().expire_deadlines();
    assert_eq!(control.snapshot().queued_queries, 0);
    let waiting = next.owner.scope().admit_query().unwrap();
    drop(grant);
    waiting.await.unwrap().release();
    assert_eq!(history.granted_at(), None);
    assert_eq!(
        history.wait_duration(Instant::now()),
        Duration::from_secs(5)
    );
    assert!(matches!(
        expired.await,
        Err(WorkError::Cancelled(CancellationReason::DeadlineExceeded))
    ));
    first.owner.complete();
    second.owner.complete_after_terminal_cancel_settled();
    next.owner.complete();
    assert_eq!(control.snapshot().root_responsibilities, 0);
}

#[tokio::test]
async fn draining_rejects_waiters_and_new_claims_without_revoking_running_work() {
    let control = statement_control(1, 1);
    let first = pending_query(&control);
    let second = pending_query(&control);
    let untouched = pending_query(&control);
    let grant = first.owner.scope().admit_query().unwrap().await.unwrap();
    let mut waiting = second.owner.scope().admit_query().unwrap();
    assert!(poll(&mut waiting).is_pending());
    control.close_root_admission();
    assert_eq!(control.snapshot().queued_queries, 0);
    assert_eq!(control.snapshot().admitted_queries, 1);
    assert!(matches!(waiting.await, Err(WorkError::Closed)));
    drop(grant);
    assert!(matches!(
        untouched.owner.scope().admit_query(),
        Err(WorkError::Closed)
    ));
    for root in [first, second, untouched] {
        root.owner.complete();
    }
    assert_eq!(control.snapshot().admitted_queries, 0);
}

#[tokio::test]
async fn all_257_original_statements_can_hold_a_real_grant() {
    let control = statement_control(257, 1);
    let mut running = Vec::new();
    for _ in 0..257 {
        let root = pending_query(&control);
        let grant = root.owner.scope().admit_query().unwrap().await.unwrap();
        assert!(grant.is_for_scope(&root.owner.scope()));
        running.push((root, grant));
    }
    assert_eq!(control.snapshot().admitted_queries, 257);
    assert_eq!(control.snapshot().queued_queries, 0);
    for (root, grant) in running {
        grant.release();
        root.owner.complete();
    }
    assert_eq!(control.snapshot().admitted_queries, 0);
    assert_eq!(control.snapshot().root_responsibilities, 0);
}

fn planning_limit(seconds: u64) -> PlanningTimeLimit {
    PlanningTimeLimit::new(
        Duration::from_secs(seconds),
        format!("{}.00s", seconds).as_str(),
    )
}

fn planning_reason(seconds: u64) -> CancellationReason {
    CancellationReason::PlanningTimeExceeded {
        limit: planning_limit(seconds),
    }
}

fn statement_with_deadline(control: &WorkloadControl, seconds: u64) -> WorkOwner {
    control
        .try_begin_root(WorkRequest {
            class: WorkClass::Query,
            deadline: Some(Instant::now() + Duration::from_secs(seconds)),
        })
        .unwrap()
        .owner
}

#[tokio::test(start_paused = true)]
async fn a_planning_limit_reaches_existing_children_and_wakes_their_waiters() {
    let control = statement_control(2, 4);
    let statement = root(&control, WorkClass::Query);
    let child = statement
        .owner
        .scope()
        .child(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let grandchild = child
        .scope()
        .child(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let requester = statement.owner.cancellation_requester();
    let started = Instant::now();
    requester.begin_planning(planning_limit(5)).unwrap();
    assert_eq!(
        control.next_deadline(),
        Some(started + Duration::from_secs(5))
    );

    let view = grandchild.scope().cancellation().unwrap();
    let mut waiting = Box::pin(view.cancelled());
    assert!(poll(&mut waiting).is_pending());
    advance(Duration::from_secs(5)).await;
    // A checkpoint sees the limit before anybody has delivered it.
    assert_eq!(view.check_reason(), Some(planning_reason(5)));
    control.expire_deadlines();
    assert_eq!(poll(&mut waiting), Poll::Ready(planning_reason(5)));
    assert_eq!(
        statement.owner.scope().cancellation().unwrap().decision(),
        Some((planning_reason(5), started + Duration::from_secs(5)))
    );
    assert_eq!(
        requester.finish_planning(),
        Err(WorkError::Cancelled(planning_reason(5)))
    );
}

#[tokio::test(start_paused = true)]
async fn a_finished_planning_segment_no_longer_limits_the_statement() {
    let control = statement_control(2, 4);
    let statement = root(&control, WorkClass::Query);
    let requester = statement.owner.cancellation_requester();
    let view = statement.owner.scope().cancellation().unwrap();
    for _ in 0..2 {
        requester.begin_planning(planning_limit(5)).unwrap();
        assert_eq!(
            requester.begin_planning(planning_limit(5)),
            Err(WorkError::Conflict),
            "segments never nest"
        );
        advance(Duration::from_secs(4)).await;
        requester.finish_planning().unwrap();
    }
    assert_eq!(control.next_deadline(), None);
    advance(Duration::from_secs(60)).await;
    control.expire_deadlines();
    assert_eq!(view.reason(), None);
    assert!(view.is_open());
}

#[tokio::test(start_paused = true)]
async fn planning_that_ends_exactly_at_its_limit_still_times_out() {
    let control = statement_control(2, 4);
    let statement = root(&control, WorkClass::Query);
    let requester = statement.owner.cancellation_requester();
    let view = statement.owner.scope().cancellation().unwrap();
    let mut waiting = Box::pin(view.cancelled());
    assert!(poll(&mut waiting).is_pending());
    requester.begin_planning(planning_limit(5)).unwrap();
    advance(Duration::from_secs(5)).await;
    assert_eq!(
        requester.finish_planning(),
        Err(WorkError::Cancelled(planning_reason(5)))
    );
    // The end of the segment delivers its own decision.
    assert_eq!(poll(&mut waiting), Poll::Ready(planning_reason(5)));
}

#[tokio::test(start_paused = true)]
async fn a_recorded_reason_survives_a_later_planning_limit() {
    let control = statement_control(2, 4);
    let statement = root(&control, WorkClass::Query);
    let requester = statement.owner.cancellation_requester();
    requester.begin_planning(planning_limit(5)).unwrap();
    requester
        .request(CancellationReason::ClientCancelRequested)
        .unwrap();
    advance(Duration::from_secs(6)).await;
    control.expire_deadlines();
    assert_eq!(
        requester.finish_planning(),
        Err(WorkError::Cancelled(
            CancellationReason::ClientCancelRequested
        ))
    );
    assert_eq!(
        requester.begin_planning(planning_limit(5)),
        Err(WorkError::Cancelled(
            CancellationReason::ClientCancelRequested
        ))
    );
}

#[tokio::test(start_paused = true)]
async fn the_earlier_of_the_statement_and_planning_limits_is_reported() {
    for (statement_seconds, planning_seconds, expected) in [
        (3, 5, CancellationReason::DeadlineExceeded),
        (5, 3, planning_reason(3)),
    ] {
        let control = statement_control(2, 4);
        let statement = statement_with_deadline(&control, statement_seconds);
        let requester = statement.cancellation_requester();
        requester
            .begin_planning(planning_limit(planning_seconds))
            .unwrap();
        let child = statement
            .scope()
            .child(WorkRequest::new(WorkClass::Query))
            .unwrap();
        // Nobody observed either limit until both had passed.
        advance(Duration::from_secs(9)).await;
        assert_eq!(
            child.scope().cancellation().unwrap().check_reason(),
            Some(expected.clone())
        );
        assert_eq!(
            requester.finish_planning(),
            Err(WorkError::Cancelled(expected))
        );
    }
}

#[tokio::test(start_paused = true)]
async fn priority_is_checked_only_before_waiting_and_does_not_reorder_fifo() {
    use novarocks_resource_group_types::{PriorityOrigin, QueryPriority};
    use std::sync::Arc;
    let schedule = |value| StatementScheduling {
        group: ResourceGroup::Global,
        priority: QueryPriority {
            value,
            origin: PriorityOrigin::Statement,
        },
    };
    let control = statement_control(1, 2);
    let first = pending_query(&control);
    let held = Arc::new(StatementPlace::default());
    held.queue(&first.owner.scope(), schedule(0), None)
        .unwrap()
        .await
        .unwrap();
    assert_eq!(control.snapshot().admitted_queries, 1);

    let refuse = |value, error| {
        let root = pending_query(&control);
        let scope = root.owner.scope();
        let place = Arc::new(StatementPlace::default());
        let result = place.queue(&scope, schedule(value), None);
        assert!(matches!(result, Err(actual) if actual == error));
        let history = scope.statement_admission().unwrap();
        assert_eq!(history.group(), ResourceGroup::Global);
        assert!(history.queued_at().is_none());
        assert!(history.dequeued_at().is_none());
        assert!(history.granted_at().is_none());
        assert!(history.released_at().is_none());
        assert_eq!(history.wait_duration(Instant::now()), Duration::ZERO);
        assert!(!place.settle());
        root.owner.complete();
    };
    for value in [0, -1, i32::MIN] {
        refuse(value, WorkError::NonPositiveQueryPriority);
        assert_eq!(control.snapshot().queued_queries, 0);
    }

    let low = pending_query(&control);
    let high = pending_query(&control);
    let early = Arc::new(StatementPlace::default());
    let late = Arc::new(StatementPlace::default());
    let one = early.queue(&low.owner.scope(), schedule(1), None).unwrap();
    let mut two = late
        .queue(&high.owner.scope(), schedule(i32::MAX), None)
        .unwrap();
    refuse(0, WorkError::QueryQueueFull(ResourceGroup::Global));
    assert_eq!(control.snapshot().queued_queries, 2);
    assert!(held.settle());
    assert!(poll(&mut two).is_pending());
    one.await.unwrap();
    assert!(early.settle());
    two.await.unwrap();
    assert!(late.settle());
    for root in [first, low, high] {
        root.owner.complete();
    }
    assert_eq!(control.snapshot().queued_queries, 0);
    assert_eq!(control.snapshot().admitted_queries, 0);
    assert_eq!(control.snapshot().root_responsibilities, 0);
}
