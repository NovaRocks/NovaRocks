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

use novarocks_workload_control::*;
use std::{
    future::Future,
    pin::Pin,
    sync::Barrier,
    task::{Context, Poll, Waker},
    time::Duration,
};
use tokio::time::Instant;

#[path = "it/fixtures.rs"]
mod fixtures;
use fixtures::{config, key, resources, root};

fn control() -> WorkloadControl {
    let control = WorkloadControl::try_new_split(config(), resources())
        .unwrap()
        .owner;
    control.mark_ready().unwrap();
    control
}
fn child(scope: &WorkScope) -> WorkOwner {
    scope.child(WorkRequest::new(WorkClass::Query)).unwrap()
}

fn poll<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    Pin::new(future).poll(&mut Context::from_waker(Waker::noop()))
}
#[test]
fn terminally_converged_root_retires_without_separate_notification() {
    let control = control();
    let work = root(&control, WorkClass::Query);

    work.owner.cancel(CancellationReason::DeadlineExceeded);

    work.business.release();
    work.owner.complete_after_terminal_cancel_settled();

    let snapshot = control.snapshot();
    assert_eq!(snapshot.root_responsibilities, 0);
}

#[test]
fn split_construction_keeps_process_progression_unique_and_service_handles_narrow() {
    let WorkloadControlParts {
        owner,
        root_admission,
        observation,
        resources,
    } = WorkloadControl::try_new_split(config(), resources()).unwrap();
    let second_admission = root_admission.clone();
    let second_observation = observation.clone();

    assert_eq!(observation.snapshot().serving, ServingState::Initializing);
    assert!(matches!(
        root_admission.try_begin_root(WorkRequest::new(WorkClass::Query)),
        Err(WorkError::NotReady)
    ));
    owner.mark_ready().unwrap();

    let work = second_admission
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    assert_eq!(second_observation.snapshot().root_responsibilities, 1);
    assert_eq!(resources.snapshot().held_bytes(), 0);

    owner.close_admission();
    assert!(matches!(
        root_admission.try_begin_root(WorkRequest::new(WorkClass::Query)),
        Err(WorkError::Closed)
    ));
    let (error, owner) = owner.shutdown().unwrap_err().into_parts();
    assert_eq!(error, WorkloadShutdownError::NotDrained);

    work.business.release();
    work.owner.complete();
    assert_eq!(observation.snapshot().root_responsibilities, 0);
    assert!(owner.shutdown().is_ok());
}

#[test]
fn shutdown_returns_the_unique_owner_when_admission_is_open() {
    let WorkloadControlParts {
        owner,
        root_admission,
        observation,
        ..
    } = WorkloadControl::try_new_split(config(), resources()).unwrap();
    owner.mark_ready().unwrap();
    let (error, owner) = owner.shutdown().unwrap_err().into_parts();
    assert_eq!(error, WorkloadShutdownError::AdmissionOpen);
    let work = root_admission
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .expect("recovering the unique owner must not close admission");
    work.business.release();
    work.owner.complete();
    owner.close_admission();
    assert!(owner.shutdown().is_ok());
    assert_eq!(observation.snapshot().serving, ServingState::Closed);
    assert!(matches!(
        root_admission.try_begin_root(WorkRequest::new(WorkClass::Query)),
        Err(WorkError::Closed)
    ));
}

#[test]
fn dropping_the_unique_owner_closes_every_existing_root_admission_handle() {
    let WorkloadControlParts {
        owner,
        root_admission,
        observation,
        ..
    } = WorkloadControl::try_new_split(config(), resources()).unwrap();
    owner.mark_ready().unwrap();
    drop(owner);

    assert_eq!(observation.snapshot().serving, ServingState::Closed);
    assert!(matches!(
        root_admission.try_begin_root(WorkRequest::new(WorkClass::Query)),
        Err(WorkError::Closed)
    ));
}

#[test]
fn dropping_an_unrecovered_shutdown_failure_closes_root_admission() {
    let WorkloadControlParts {
        owner,
        root_admission,
        observation,
        ..
    } = WorkloadControl::try_new_split(config(), resources()).unwrap();
    owner.mark_ready().unwrap();
    let failure = owner.shutdown().unwrap_err();
    assert_eq!(failure.error(), WorkloadShutdownError::AdmissionOpen);
    drop(failure);

    assert_eq!(observation.snapshot().serving, ServingState::Closed);
    assert!(matches!(
        root_admission.try_begin_root(WorkRequest::new(WorkClass::Query)),
        Err(WorkError::Closed)
    ));
}

#[tokio::test]
async fn progress_wait_wakes_when_close_immediately_drains_the_authority() {
    let WorkloadControlParts {
        owner, observation, ..
    } = WorkloadControl::try_new_split(config(), resources()).unwrap();
    let after = owner.progress_revision();
    let mut progress = Box::pin(owner.wait_progress(after));
    assert!(poll(&mut progress).is_pending());

    owner.close_admission();
    assert!(matches!(
        progress.await,
        WorkloadProgress::Drained(revision) if revision != after
    ));
    assert_eq!(observation.snapshot().serving, ServingState::Closed);
}

#[tokio::test]
async fn progress_wait_wakes_for_each_step_until_the_last_node_is_drained() {
    let WorkloadControlParts {
        owner,
        root_admission,
        ..
    } = WorkloadControl::try_new_split(config(), resources()).unwrap();
    owner.mark_ready().unwrap();
    let work = root_admission
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    owner.close_admission();

    let revision = owner.progress_revision();
    let mut progress = Box::pin(owner.wait_progress(revision));
    assert!(poll(&mut progress).is_pending());
    work.business.release();
    let progress = progress.await;
    assert!(matches!(progress, WorkloadProgress::StateChanged(_)));

    let mut drained = Box::pin(owner.wait_progress(progress.revision()));
    assert!(poll(&mut drained).is_pending());
    work.owner.complete();
    assert!(matches!(drained.await, WorkloadProgress::Drained(_)));
}

#[tokio::test]
async fn progress_wait_wakes_when_the_last_local_resource_is_released() {
    let WorkloadControlParts {
        owner,
        root_admission,
        resources,
        ..
    } = WorkloadControl::try_new_split(config(), resources()).unwrap();
    owner.mark_ready().unwrap();
    let work = root_admission
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let scope = work.owner.scope();
    let reservation = resources.reserve(&scope, 16, ResourceClass::Data).unwrap();
    owner.close_admission();
    work.business.release();
    work.owner.complete();

    let revision = owner.progress_revision();
    let mut drained = Box::pin(owner.wait_progress(revision));
    assert!(poll(&mut drained).is_pending());
    drop(reservation);
    assert!(matches!(drained.await, WorkloadProgress::Drained(_)));
}

#[test]
fn construction_does_not_admit_work_and_closed_roles_never_reopen() {
    let control = WorkloadControl::try_new_split(config(), resources())
        .unwrap()
        .owner;
    assert_eq!(control.snapshot().serving, ServingState::Initializing);
    assert!(matches!(
        control.try_begin_root(WorkRequest::new(WorkClass::Query)),
        Err(WorkError::NotReady)
    ));
    control.mark_ready().unwrap();
    control.mark_ready().unwrap();
    assert_eq!(control.snapshot().serving, ServingState::Ready);
    let work = control
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    control.close_admission();
    assert_eq!(control.snapshot().serving, ServingState::Closed);
    assert_eq!(control.mark_ready(), Err(WorkError::Closed));
    work.owner.complete();
    work.business.release();
    assert_eq!(control.snapshot().root_responsibilities, 0);
}

#[tokio::test]
async fn one_mv_four_queries_charge_one_business_and_four_independent_executions() {
    let control = control();
    let mv = root(&control, WorkClass::MaterializedView);
    let scope = mv.owner.scope();
    let children = (0..4).map(|_| child(&scope)).collect::<Vec<_>>();
    let aliases = children
        .iter()
        .flat_map(|owner| [owner.scope(), owner.scope()])
        .collect::<Vec<_>>();
    let stages = aliases
        .iter()
        .step_by(2)
        .map(|scope| scope.track_stage(Stage::Execution).unwrap())
        .collect::<Vec<_>>();
    let snapshot = control.snapshot();
    assert_eq!(
        (
            snapshot.root_responsibilities,
            snapshot.businesses,
            snapshot.execution
        ),
        (1, 1, 4)
    );
    assert_eq!(snapshot.scopes.len(), 5);
    mv.owner.complete();
    mv.business.release();
    assert_eq!(control.snapshot().root_responsibilities, 1);
    drop(stages);
    for child in children {
        child.complete();
    }
    scope.wait_released().await;
    assert_eq!(control.snapshot().root_responsibilities, 0);
    assert_eq!(scope.check(), Err(WorkError::Released));
}

#[tokio::test]
async fn parent_waiting_for_children_holds_no_idle_stage_capacity() {
    let control = control();
    let mv = root(&control, WorkClass::MaterializedView);
    let scope = mv.owner.scope();
    let preparation = scope.track_stage(Stage::Preparation).unwrap();
    let child = child(&scope);
    preparation.release();
    let run = child.scope().track_stage(Stage::Execution).unwrap();
    mv.owner.complete();
    mv.business.release();
    let snapshot = control.snapshot();
    assert_eq!(snapshot.preparation, 0);
    assert_eq!(snapshot.execution, 1);
    assert_eq!(snapshot.root_responsibilities, 1);
    run.release();
    child.complete();
    scope.wait_released().await;
}

#[tokio::test(start_paused = true)]
async fn deadlines_are_inherited_and_wake_waiters_without_releasing_running_work() {
    let control = control();
    let now = Instant::now();
    let parent = control
        .try_begin_root(WorkRequest {
            class: WorkClass::MaterializedView,
            deadline: Some(now + Duration::from_secs(5)),
        })
        .unwrap();
    let child = parent
        .owner
        .scope()
        .child(WorkRequest {
            class: WorkClass::Query,
            deadline: Some(now + Duration::from_secs(30)),
        })
        .unwrap();
    let view = child.scope().cancellation().unwrap();
    assert_eq!(view.deadline(), Some(now + Duration::from_secs(5)));
    let running = child
        .scope()
        .register_obligation(key(1), ObligationKind::RunningWork)
        .unwrap();
    let blocker = root(&control, WorkClass::Query);
    let b1 = blocker.owner.scope().track_stage(Stage::Execution).unwrap();
    let b2 = blocker
        .owner
        .scope()
        .child(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let b2_run = b2.scope().track_stage(Stage::Execution).unwrap();
    let mut waiting = Box::pin(view.cancelled());
    assert!(poll(&mut waiting).is_pending());
    tokio::time::advance(Duration::from_secs(5)).await;
    assert_eq!(waiting.await, CancellationReason::DeadlineExceeded);
    control.expire_deadlines();
    let before = control.snapshot();
    assert_eq!(before.execution, 2);
    assert!(before.scopes.iter().any(|node| node.obligations.len() == 1));
    parent.owner.complete();
    parent.business.release();
    child.complete();
    assert_eq!(control.snapshot().root_responsibilities, 2);
    assert!(running.resolve());
    assert_eq!(control.snapshot().root_responsibilities, 1);
    drop((b1, b2_run));
}

#[tokio::test]
async fn cancellation_is_first_wins_downward_and_has_no_lost_subscription() {
    let control = control();
    let parent = root(&control, WorkClass::MaterializedView);
    let a = child(&parent.owner.scope());
    let b = child(&parent.owner.scope());
    a.cancel(CancellationReason::Requested);
    parent.owner.cancel(CancellationReason::ServerShutdown);
    assert_eq!(
        a.scope().cancellation().unwrap().cancelled().await,
        CancellationReason::Requested
    );
    assert_eq!(
        b.scope().cancellation().unwrap().cancelled().await,
        CancellationReason::ServerShutdown
    );
    assert!(matches!(
        parent
            .owner
            .scope()
            .child(WorkRequest::new(WorkClass::Query)),
        Err(WorkError::Cancelled(_))
    ));
    assert!(matches!(
        a.scope().track_stage(Stage::Preparation),
        Err(WorkError::Cancelled(_))
    ));
}

#[tokio::test]
async fn cloned_cancellation_requester_is_first_wins_and_downward_only() {
    let control = control();
    let parent = root(&control, WorkClass::MaterializedView);
    let target = child(&parent.owner.scope());
    let descendant = child(&target.scope());
    let sibling = child(&parent.owner.scope());
    let requester = target.cancellation_requester();

    assert_eq!(
        requester
            .request_with_outcome(CancellationReason::ExplicitKill {
                requester_session: 41,
            })
            .unwrap(),
        WorkCancellationRequestOutcome::Requested
    );
    assert_eq!(
        requester
            .clone()
            .request_with_outcome(CancellationReason::ServerShutdown)
            .unwrap(),
        WorkCancellationRequestOutcome::AlreadyRequested(CancellationReason::ExplicitKill {
            requester_session: 41,
        })
    );

    let expected = CancellationReason::ExplicitKill {
        requester_session: 41,
    };
    assert_eq!(
        target.scope().cancellation().unwrap().reason(),
        Some(expected.clone())
    );
    assert_eq!(
        descendant.scope().cancellation().unwrap().reason(),
        Some(expected)
    );
    assert_eq!(parent.owner.scope().cancellation().unwrap().reason(), None);
    assert_eq!(sibling.scope().cancellation().unwrap().reason(), None);
}

#[test]
fn success_seal_and_cancellation_share_one_first_wins_authority() {
    let control = control();
    let sealed = root(&control, WorkClass::Query);
    let sealer = sealed.owner.success_sealer();
    let requester = sealed.owner.cancellation_requester();

    assert_eq!(sealer.seal().unwrap(), WorkSuccessSealOutcome::Sealed);
    assert_eq!(
        requester
            .request_with_outcome(CancellationReason::ServerShutdown)
            .unwrap(),
        WorkCancellationRequestOutcome::SuccessSealed
    );
    assert_eq!(sealed.owner.scope().cancellation().unwrap().reason(), None);

    let cancelled = root(&control, WorkClass::Query);
    let sealer = cancelled.owner.success_sealer();
    assert_eq!(
        cancelled
            .owner
            .cancellation_requester()
            .request_with_outcome(CancellationReason::ExplicitKill {
                requester_session: 9,
            })
            .unwrap(),
        WorkCancellationRequestOutcome::Requested
    );
    assert_eq!(
        sealer.seal().unwrap(),
        WorkSuccessSealOutcome::Cancelled(CancellationReason::ExplicitKill {
            requester_session: 9,
        })
    );
}

#[test]
fn success_seal_and_direct_request_are_linearizable_under_race() {
    for _ in 0..64 {
        let control = control();
        let work = root(&control, WorkClass::Query);
        let sealer = work.owner.success_sealer();
        let requester = work.owner.cancellation_requester();
        let barrier = Barrier::new(3);
        let (seal, cancel) = std::thread::scope(|threads| {
            let seal = threads.spawn(|| {
                barrier.wait();
                sealer.seal().unwrap()
            });
            let cancel = threads.spawn(|| {
                barrier.wait();
                requester
                    .request_with_outcome(CancellationReason::ServerShutdown)
                    .unwrap()
            });
            barrier.wait();
            (seal.join().unwrap(), cancel.join().unwrap())
        });
        match (seal, cancel) {
            (WorkSuccessSealOutcome::Sealed, WorkCancellationRequestOutcome::SuccessSealed) => {
                assert_eq!(work.owner.scope().cancellation().unwrap().reason(), None);
            }
            (
                WorkSuccessSealOutcome::Cancelled(CancellationReason::ServerShutdown),
                WorkCancellationRequestOutcome::Requested,
            ) => {
                assert_eq!(
                    work.owner.scope().cancellation().unwrap().reason(),
                    Some(CancellationReason::ServerShutdown)
                );
            }
            other => panic!("non-linearizable seal/request outcome: {other:?}"),
        }
    }
}

#[test]
fn expired_deadline_wins_before_success_seal() {
    let control = control();
    let mut request = WorkRequest::new(WorkClass::Query);
    request.deadline = Some(Instant::now() + Duration::from_millis(1));
    let work = control.try_begin_root(request).unwrap();
    std::thread::sleep(Duration::from_millis(5));

    assert_eq!(
        work.owner.success_sealer().seal().unwrap(),
        WorkSuccessSealOutcome::Cancelled(CancellationReason::DeadlineExceeded)
    );
    assert_eq!(
        work.owner.scope().cancellation().unwrap().reason(),
        Some(CancellationReason::DeadlineExceeded)
    );
}

#[test]
fn cancellation_requester_neither_releases_nor_retains_responsibility() {
    let control = control();
    let work = root(&control, WorkClass::Query);
    let requester = work.owner.cancellation_requester();
    let execution = work.owner.scope().track_stage(Stage::Execution).unwrap();
    let obligation = work
        .owner
        .scope()
        .register_obligation(key(90), ObligationKind::RunningWork)
        .unwrap();

    requester
        .request(CancellationReason::ClientDisconnected)
        .unwrap();
    let snapshot = control.snapshot();
    let scope = snapshot
        .scopes
        .iter()
        .find(|scope| scope.id == work.owner.scope().id())
        .unwrap();
    assert_eq!(snapshot.execution, 1);
    assert_eq!(scope.owner, OwnerState::Active);
    assert!(scope.business_admitted);
    assert_eq!(scope.obligations.len(), 1);

    drop(execution);
    assert!(obligation.resolve());
    work.owner.complete();
    work.business.release();
    assert_eq!(control.snapshot().root_responsibilities, 0);
    assert_eq!(
        requester.request(CancellationReason::Requested),
        Err(WorkError::Released)
    );
}

#[tokio::test]
async fn grant_receipt_racing_cancellation_returns_capacity_exactly_once() {
    let control = control();
    for _ in 0..64 {
        let work = root(&control, WorkClass::Query);
        let mut admission = work.owner.scope().admit_query().unwrap();
        let barrier = Barrier::new(2);
        std::thread::scope(|threads| {
            threads.spawn(|| {
                barrier.wait();
                work.owner.cancel(CancellationReason::Requested);
            });
            barrier.wait();
            match poll(&mut admission) {
                Poll::Ready(Ok(permit)) => drop(permit),
                Poll::Ready(Err(WorkError::Cancelled(_))) => {}
                other => panic!(
                    "Unexpected admission state: {}",
                    if other.is_pending() {
                        "pending"
                    } else {
                        "error"
                    }
                ),
            }
        });
        assert_eq!(control.snapshot().admitted_queries, 0);
        work.owner.complete();
        work.business.release();
    }
    assert_eq!(control.snapshot().root_responsibilities, 0);
}

#[test]
fn stage_capability_and_resource_authority_are_bound_to_the_exact_scope() {
    let control = control();
    let foreign = WorkloadControl::try_new_split(config(), resources())
        .unwrap()
        .owner;
    let a = root(&control, WorkClass::Query);
    let b = root(&control, WorkClass::Query);
    let c = root(&foreign, WorkClass::Query);
    let permit = a.owner.scope().track_stage(Stage::Preparation).unwrap();
    assert_eq!(
        permit.check(&b.owner.scope(), Stage::Preparation),
        Err(WorkError::ForeignAuthority)
    );
    assert_eq!(
        permit.check(&a.owner.scope(), Stage::Execution),
        Err(WorkError::Conflict)
    );
    assert!(matches!(
        a.owner.scope().track_stage(Stage::Preparation),
        Err(WorkError::AlreadyAdmitted)
    ));
    assert!(matches!(
        control
            .resources()
            .unwrap()
            .reserve(&c.owner.scope(), 1, ResourceClass::Data),
        Err(WorkError::ForeignAuthority)
    ));
}

#[test]
fn reservation_and_usage_share_one_charge_and_slices_keep_the_original_allocation() {
    let control = control();
    let work = root(&control, WorkClass::Query);
    let scope = work.owner.scope();
    let resources = control.resources().unwrap();
    let mut reservation = resources.reserve(&scope, 100, ResourceClass::Data).unwrap();
    let allocation = reservation.charge(80).unwrap();
    let slice = allocation.clone();
    let snapshot = resources.snapshot();
    assert_eq!(
        (
            snapshot.data_reserved_bytes,
            snapshot.data_used_bytes,
            snapshot.held_bytes()
        ),
        (20, 80, 100)
    );
    assert!(matches!(reservation.grow(13), Err(WorkError::Capacity(_))));
    reservation.grow(12).unwrap();
    assert_eq!(resources.snapshot().held_bytes(), 112);
    drop(reservation);
    assert_eq!(resources.snapshot().held_bytes(), 80);
    work.owner.complete();
    work.business.release();
    drop(allocation);
    assert_eq!(resources.snapshot().data_used_bytes, 80);
    assert_eq!(control.snapshot().root_responsibilities, 1);
    drop(slice);
    assert_eq!(resources.snapshot().held_bytes(), 0);
    assert_eq!(control.snapshot().root_responsibilities, 0);
}

#[test]
fn commit_wait_releases_execution_but_keeps_output_and_business_responsibility() {
    let control = control();
    let work = root(&control, WorkClass::MaterializedView);
    let query = child(&work.owner.scope());
    let execution = query.scope().track_stage(Stage::Execution).unwrap();
    let mut reserve = control
        .resources()
        .unwrap()
        .reserve(&query.scope(), 64, ResourceClass::Data)
        .unwrap();
    let output = reserve.charge(48).unwrap();
    drop((execution, reserve));
    let commit = work
        .owner
        .scope()
        .register_obligation(key(1), ObligationKind::ExternalCompletion)
        .unwrap();
    query.complete();
    let snapshot = control.snapshot();
    assert_eq!((snapshot.execution, snapshot.businesses), (0, 1));
    assert_eq!(control.resources().unwrap().snapshot().data_used_bytes, 48);
    drop(output);
    assert_eq!(control.snapshot().scopes.len(), 1);
    work.owner.complete();
    work.business.release();
    assert_eq!(control.snapshot().root_responsibilities, 1);
    commit.resolve();
    assert_eq!(control.snapshot().root_responsibilities, 0);
}

#[test]
fn allocation_handoff_is_atomic_and_foreign_processes_cannot_receive_it() {
    let control = control();
    let other_control = WorkloadControl::try_new_split(config(), resources())
        .unwrap()
        .owner;
    let a = root(&control, WorkClass::Query);
    let b = root(&control, WorkClass::Query);
    let foreign = root(&other_control, WorkClass::Query);
    let mut reservation = control
        .resources()
        .unwrap()
        .reserve(&a.owner.scope(), 80, ResourceClass::Data)
        .unwrap();
    let allocation = reservation.charge(80).unwrap();
    drop(reservation);
    a.owner.complete();
    a.business.release();
    assert_eq!(
        allocation.transfer_to(&foreign.owner.scope()),
        Err(WorkError::ForeignAuthority)
    );
    allocation.transfer_to(&b.owner.scope()).unwrap();
    assert_eq!(control.resources().unwrap().snapshot().held_bytes(), 80);
    assert_eq!(control.snapshot().root_responsibilities, 1);
    b.owner.complete();
    b.business.release();
    drop(allocation);
    assert_eq!(control.snapshot().root_responsibilities, 0);
}

#[tokio::test]
async fn data_saturation_and_cancellation_preserve_control_progress_and_memory() {
    let control = control();
    let works = (0..5)
        .map(|_| root(&control, WorkClass::Query))
        .collect::<Vec<_>>();
    let mut reserve = control
        .resources()
        .unwrap()
        .reserve(&works[0].owner.scope(), 112, ResourceClass::Data)
        .unwrap();
    let data = reserve.charge(112).unwrap();
    let views = works
        .iter()
        .map(|work| work.owner.scope().cancellation().unwrap())
        .collect::<Vec<_>>();
    for work in &works {
        work.owner.cancel(CancellationReason::Requested);
    }
    for view in views {
        assert_eq!(view.cancelled().await, CancellationReason::Requested);
    }
    assert!(matches!(
        control
            .resources()
            .unwrap()
            .reserve(&works[1].owner.scope(), 1, ResourceClass::Data),
        Err(WorkError::Cancelled(_))
    ));
    let mut control_reserve = control
        .resources()
        .unwrap()
        .reserve(&works[0].owner.scope(), 16, ResourceClass::Control)
        .unwrap();
    let control_bytes = control_reserve.charge(16).unwrap();
    assert_eq!(control.resources().unwrap().snapshot().held_bytes(), 128);
    assert_eq!(control.resources().unwrap().snapshot().data_used_bytes, 112);
    drop((data, reserve, control_bytes, control_reserve));
    for work in works {
        work.owner.complete();
        work.business.release();
    }
    assert_eq!(control.snapshot().root_responsibilities, 0);
}

#[tokio::test]
async fn allocation_waiter_wakes_on_real_release_and_cancel() {
    let control = control();
    let a = root(&control, WorkClass::Query);
    let b = root(&control, WorkClass::Query);
    let authority = control.resources().unwrap();
    let reserve = authority
        .reserve(&a.owner.scope(), 112, ResourceClass::Data)
        .unwrap();
    let scope = b.owner.scope();
    let mut waiting = Box::pin(authority.wait_for_capacity(
        &scope,
        16,
        ResourceClass::Data,
        Instant::now() + Duration::from_secs(30),
    ));
    assert!(poll(&mut waiting).is_pending());
    assert_eq!(control.snapshot().resource_waiters, 1);
    b.owner.cancel(CancellationReason::Requested);
    assert!(matches!(waiting.await, Err(WorkError::Cancelled(_))));
    assert_eq!(control.snapshot().resource_waiters, 0);
    assert_eq!(authority.snapshot().held_bytes(), 112);
    let c = root(&control, WorkClass::Query);
    let scope = c.owner.scope();
    let mut waiting = Box::pin(authority.wait_for_capacity(
        &scope,
        16,
        ResourceClass::Data,
        Instant::now() + Duration::from_secs(30),
    ));
    assert!(poll(&mut waiting).is_pending());
    drop(reserve);
    waiting.await.unwrap();
    assert_eq!(control.snapshot().resource_waiters, 0);
    assert!(matches!(
        authority
            .wait_for_capacity(
                &scope,
                113,
                ResourceClass::Data,
                Instant::now() + Duration::from_secs(30)
            )
            .await,
        Err(WorkError::Capacity(_))
    ));
}

#[test]
fn stale_obligation_handle_cannot_resolve_a_new_generation() {
    let control = control();
    let work = root(&control, WorkClass::Query);
    let scope = work.owner.scope();
    let old = scope
        .register_obligation(key(1), ObligationKind::ExternalCompletion)
        .unwrap();
    assert!(matches!(
        scope.register_obligation(key(1), ObligationKind::RunningWork),
        Err(WorkError::Conflict)
    ));
    assert!(old.resolve());
    let new = scope
        .register_obligation(key(1), ObligationKind::ExternalCompletion)
        .unwrap();
    assert!(!old.resolve());
    assert_eq!(old.observe_usage(0), Err(WorkError::Released));
    assert_eq!(control.snapshot().obligations, 1);
    new.resolve();
}

#[test]
fn owner_drop_or_handoff_does_not_erase_unresolved_responsibility() {
    let control = control();
    let work = root(&control, WorkClass::Query);
    let scope = work.owner.scope();
    let unknown = scope
        .register_obligation(key(1), ObligationKind::ExternalCompletion)
        .unwrap();
    let owner = work.owner.handoff().unwrap();
    assert_eq!(control.snapshot().scopes[0].handoffs, 1);
    drop(owner);
    work.business.release();
    assert_eq!(control.snapshot().scopes[0].owner, OwnerState::Orphaned);
    let owner = control.adopt(scope.id()).unwrap();
    assert!(matches!(
        control.adopt(scope.id()),
        Err(WorkError::OwnerStillPresent)
    ));
    owner.complete();
    assert_eq!(control.snapshot().root_responsibilities, 1);
    unknown.resolve();
    assert_eq!(control.snapshot().root_responsibilities, 0);
}

#[test]
fn closing_admission_and_releasing_business_do_not_free_root_responsibility() {
    let control = control();
    let work = root(&control, WorkClass::Query);
    work.business.release();
    assert_eq!(control.snapshot().businesses, 0);
    let another = root(&control, WorkClass::Query);
    assert_eq!(control.snapshot().root_responsibilities, 2);
    another.business.release();
    another.owner.complete();
    control.close_admission();
    assert!(matches!(
        control.try_begin_root(WorkRequest::new(WorkClass::Query)),
        Err(WorkError::Closed)
    ));
    let child = child(&work.owner.scope());
    child.complete();
    work.owner.complete();
    assert_eq!(control.snapshot().root_responsibilities, 0);
}

#[test]
fn an_empty_reservation_has_no_release_claim_and_cannot_revive_completed_work() {
    let control = control();
    let work = root(&control, WorkClass::Query);
    let scope = work.owner.scope();
    let mut reserve = control
        .resources()
        .unwrap()
        .reserve(&scope, 10, ResourceClass::Data)
        .unwrap();
    reserve.release_unused(10).unwrap();
    assert_eq!(control.snapshot().scopes[0].resource_holders, 0);
    reserve.grow(10).unwrap();
    let allocation = reserve.charge(10).unwrap();
    assert_eq!(control.snapshot().scopes[0].resource_holders, 1);
    work.owner.complete();
    work.business.release();
    drop(allocation);
    assert_eq!(control.snapshot().root_responsibilities, 0);
    assert_eq!(reserve.grow(1), Err(WorkError::Released));
    reserve.release_unused(0).unwrap();
    drop(reserve);
}

#[test]
fn supervisor_recovers_an_existing_obligation_without_reopening_work() {
    let control = control();
    let work = root(&control, WorkClass::Query);
    let scope = work.owner.scope();
    let unknown = scope
        .register_obligation(key(1), ObligationKind::ExternalCompletion)
        .unwrap();
    drop(unknown);
    work.owner.complete();
    work.business.release();
    let reporter = control.recover_obligation(scope.id(), key(1)).unwrap();
    assert_eq!(scope.check(), Err(WorkError::Released));
    assert_eq!(control.snapshot().obligations, 1);
    reporter.mark_current_unknown().unwrap();
    reporter.resolve();
    assert_eq!(control.snapshot().root_responsibilities, 0);
    assert!(matches!(
        control.recover_obligation(scope.id(), key(1)),
        Err(WorkError::Released)
    ));
}

#[tokio::test(start_paused = true)]
async fn resource_wait_timeout_is_absolute_despite_repeated_capacity_notifications() {
    let control = control();
    let blocker = root(&control, WorkClass::Query);
    let work = root(&control, WorkClass::Query);
    let authority = control.resources().unwrap();
    let memory = authority
        .reserve(&blocker.owner.scope(), 112, ResourceClass::Data)
        .unwrap();
    let scope = work.owner.scope();
    let mut waiting = Box::pin(authority.wait_for_capacity(
        &scope,
        1,
        ResourceClass::Data,
        Instant::now() + Duration::from_secs(30),
    ));
    assert!(poll(&mut waiting).is_pending());
    for _ in 0..2 {
        tokio::time::advance(Duration::from_secs(10)).await;
        let signal = authority
            .reserve(&blocker.owner.scope(), 1, ResourceClass::Control)
            .unwrap();
        drop(signal);
        assert!(poll(&mut waiting).is_pending());
    }
    tokio::time::advance(Duration::from_secs(10)).await;
    assert_eq!(waiting.await, Err(WorkError::CapacityWaitTimeout));
    assert_eq!(control.snapshot().resource_waiters, 0);
    assert_eq!(scope.check(), Ok(()));
    assert_eq!(scope.cancellation().unwrap().reason(), None);
    assert_eq!(authority.snapshot().held_bytes(), 112);
    drop(memory);
    authority
        .wait_for_capacity(
            &scope,
            1,
            ResourceClass::Data,
            Instant::now() + Duration::from_secs(30),
        )
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn resource_wait_uses_the_earlier_inherited_query_deadline() {
    let control = control();
    let blocker = root(&control, WorkClass::Query);
    let work = control
        .try_begin_root(WorkRequest {
            class: WorkClass::MaterializedView,
            deadline: Some(Instant::now() + Duration::from_secs(3)),
        })
        .unwrap();
    let query = work
        .owner
        .scope()
        .child(WorkRequest {
            class: WorkClass::Query,
            deadline: Some(Instant::now() + Duration::from_secs(60)),
        })
        .unwrap();
    let authority = control.resources().unwrap();
    let memory = authority
        .reserve(&blocker.owner.scope(), 112, ResourceClass::Data)
        .unwrap();
    let scope = query.scope();
    let mut waiting = Box::pin(authority.wait_for_capacity(
        &scope,
        1,
        ResourceClass::Data,
        Instant::now() + Duration::from_secs(30),
    ));
    assert!(poll(&mut waiting).is_pending());
    tokio::time::advance(Duration::from_secs(3)).await;
    assert_eq!(
        waiting.await,
        Err(WorkError::Cancelled(CancellationReason::DeadlineExceeded))
    );
    assert_eq!(authority.snapshot().held_bytes(), 112);
    drop(memory);
}

#[tokio::test(start_paused = true)]
async fn cleanup_capacity_wait_is_bounded_even_when_data_work_is_cancelled() {
    let control = control();
    let blocker = root(&control, WorkClass::Query);
    let work = root(&control, WorkClass::Query);
    work.owner.cancel(CancellationReason::Requested);
    let authority = control.resources().unwrap();
    let memory = authority
        .reserve(&blocker.owner.scope(), 16, ResourceClass::Control)
        .unwrap();
    let scope = work.owner.scope();
    let mut waiting = Box::pin(authority.wait_for_capacity(
        &scope,
        1,
        ResourceClass::Control,
        Instant::now() + Duration::from_secs(30),
    ));
    assert!(poll(&mut waiting).is_pending());
    tokio::time::advance(Duration::from_secs(30)).await;
    assert_eq!(waiting.await, Err(WorkError::CapacityWaitTimeout));
    assert_eq!(
        scope.cancellation().unwrap().reason(),
        Some(CancellationReason::Requested)
    );
    assert_eq!(authority.snapshot().control_reserved_bytes, 16);
    drop(memory);
}

#[tokio::test(start_paused = true)]
async fn cleanup_capacity_can_become_available_after_inherited_deadline_expires() {
    let control = control();
    let blocker = root(&control, WorkClass::Query);
    let work = control
        .try_begin_root(WorkRequest {
            class: WorkClass::MaterializedView,
            deadline: Some(Instant::now() + Duration::from_secs(1)),
        })
        .unwrap();
    let query = child(&work.owner.scope());
    let scope = query.scope();
    let authority = control.resources().unwrap();
    let memory = authority
        .reserve(&blocker.owner.scope(), 16, ResourceClass::Control)
        .unwrap();
    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(
        scope.check(),
        Err(WorkError::Cancelled(CancellationReason::DeadlineExceeded))
    );

    let mut waiting = Box::pin(authority.wait_for_capacity(
        &scope,
        1,
        ResourceClass::Control,
        Instant::now() + Duration::from_secs(30),
    ));
    assert!(poll(&mut waiting).is_pending());
    assert_eq!(control.snapshot().resource_waiters, 1);
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(poll(&mut waiting).is_pending());
    drop(memory);
    waiting.await.unwrap();
    assert_eq!(control.snapshot().resource_waiters, 0);
    let cleanup = authority
        .reserve(&scope, 1, ResourceClass::Control)
        .unwrap();
    assert_eq!(authority.snapshot().control_reserved_bytes, 1);
    assert_eq!(
        scope.check(),
        Err(WorkError::Cancelled(CancellationReason::DeadlineExceeded))
    );
    drop(cleanup);
}

#[tokio::test(start_paused = true)]
async fn cleanup_capacity_uses_its_full_independent_timeout_after_parent_deadline() {
    let control = control();
    let blocker = root(&control, WorkClass::Query);
    let work = control
        .try_begin_root(WorkRequest {
            class: WorkClass::MaterializedView,
            deadline: Some(Instant::now() + Duration::from_secs(1)),
        })
        .unwrap();
    let query = child(&work.owner.scope());
    let scope = query.scope();
    let authority = control.resources().unwrap();
    let memory = authority
        .reserve(&blocker.owner.scope(), 16, ResourceClass::Control)
        .unwrap();
    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(
        scope.check(),
        Err(WorkError::Cancelled(CancellationReason::DeadlineExceeded))
    );

    let mut waiting = Box::pin(authority.wait_for_capacity(
        &scope,
        1,
        ResourceClass::Control,
        Instant::now() + Duration::from_secs(2),
    ));
    assert!(poll(&mut waiting).is_pending());
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(poll(&mut waiting).is_pending());
    tokio::time::advance(Duration::from_secs(1)).await;
    assert_eq!(waiting.await, Err(WorkError::CapacityWaitTimeout));
    assert_eq!(control.snapshot().resource_waiters, 0);
    assert_eq!(authority.snapshot().control_reserved_bytes, 16);
    assert_eq!(
        scope.cancellation().unwrap().reason(),
        Some(CancellationReason::DeadlineExceeded)
    );
    drop(memory);
}

#[tokio::test]
async fn resource_wait_registration_is_unique_under_concurrent_polling() {
    let control = control();
    let blocker = root(&control, WorkClass::Query);
    let work = root(&control, WorkClass::Query);
    let authority = control.resources().unwrap();
    let memory = authority
        .reserve(&blocker.owner.scope(), 112, ResourceClass::Data)
        .unwrap();
    let scope = work.owner.scope();
    let start = Barrier::new(2);
    let polled = Barrier::new(2);
    let runtime = tokio::runtime::Handle::current();
    let outcomes = std::thread::scope(|threads| {
        let threads = (0..2)
            .map(|_| {
                threads.spawn(|| {
                    let _runtime = runtime.enter();
                    let mut waiting = Box::pin(authority.wait_for_capacity(
                        &scope,
                        1,
                        ResourceClass::Data,
                        Instant::now() + Duration::from_secs(30),
                    ));
                    start.wait();
                    let outcome = poll(&mut waiting);
                    // Keep the winning registration alive until both calls have polled.
                    polled.wait();
                    outcome
                })
            })
            .collect::<Vec<_>>();
        threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| outcome.is_pending())
            .count(),
        1
    );
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(
                outcome,
                Poll::Ready(Err(WorkError::AlreadyWaitingForResource(
                    ResourceClass::Data
                )))
            ))
            .count(),
        1
    );
    assert_eq!(control.snapshot().queued_queries, 0);
    assert_eq!(control.snapshot().resource_waiters, 0);
    assert_eq!(control.snapshot().peak_queued_queries, 0);
    assert_eq!(authority.snapshot().held_bytes(), 112);
    drop(memory);
}

#[tokio::test]
async fn distinct_resource_classes_have_distinct_bounded_registrations() {
    let control = control();
    let blocker = root(&control, WorkClass::Query);
    let work = root(&control, WorkClass::Query);
    let authority = control.resources().unwrap();
    let data = authority
        .reserve(&blocker.owner.scope(), 112, ResourceClass::Data)
        .unwrap();
    let cleanup = authority
        .reserve(&blocker.owner.scope(), 16, ResourceClass::Control)
        .unwrap();
    let scope = work.owner.scope();
    let mut data_wait = Box::pin(authority.wait_for_capacity(
        &scope,
        100,
        ResourceClass::Data,
        Instant::now() + Duration::from_secs(30),
    ));
    let mut control_wait = Box::pin(authority.wait_for_capacity(
        &scope,
        10,
        ResourceClass::Control,
        Instant::now() + Duration::from_secs(30),
    ));
    assert!(poll(&mut data_wait).is_pending());
    assert!(poll(&mut control_wait).is_pending());
    let snapshot = control.snapshot();
    assert_eq!((snapshot.resource_waiters, snapshot.queued_queries), (2, 0));
    let pending = snapshot
        .scopes
        .iter()
        .find(|node| node.id == scope.id())
        .unwrap();
    assert_eq!(
        (
            pending.resource_waiters,
            pending.resource_holders,
            pending.reserved_bytes,
            pending.used_bytes
        ),
        (2, 0, 0, 0)
    );
    assert_eq!(authority.snapshot().held_bytes(), 128);
    drop((data_wait, control_wait));
    assert_eq!(control.snapshot().queued_queries, 0);
    let mut replacement = Box::pin(authority.wait_for_capacity(
        &scope,
        1,
        ResourceClass::Data,
        Instant::now() + Duration::from_secs(30),
    ));
    assert!(poll(&mut replacement).is_pending());
    drop(replacement);
    assert_eq!(control.snapshot().queued_queries, 0);
    drop((data, cleanup));
}

#[tokio::test]
async fn resource_waits_do_not_consume_statement_queue_entries() {
    let mut limits = config();
    limits.query_concurrency_limit = 1;
    limits.waiting_limit = 1;
    let control = WorkloadControl::try_new_split(limits, resources())
        .unwrap()
        .owner;
    let blocker = root(&control, WorkClass::Query);
    let permit = blocker.owner.scope().admit_query().unwrap().await.unwrap();
    let waiting = root(&control, WorkClass::Query);
    let statement = waiting.owner.scope().admit_query().unwrap();
    let authority = control.resources().unwrap();
    let memory = authority
        .reserve(&blocker.owner.scope(), 112, ResourceClass::Data)
        .unwrap();
    let children: Vec<_> = (0..4).map(|_| child(&blocker.owner.scope())).collect();
    let scopes: Vec<_> = children.iter().map(|child| child.scope()).collect();
    let mut resources: Vec<_> = scopes
        .iter()
        .map(|scope| {
            Box::pin(authority.wait_for_capacity(
                scope,
                1,
                ResourceClass::Data,
                Instant::now() + Duration::from_secs(30),
            ))
        })
        .collect();
    assert!(
        resources
            .iter_mut()
            .all(|waiting| poll(waiting).is_pending())
    );
    assert_eq!(control.snapshot().resource_waiters, 4);
    assert_eq!(control.snapshot().queued_queries, 1);
    drop(permit);
    let grant = statement.await.unwrap();
    assert_eq!(control.snapshot().queued_queries, 0);
    drop(memory);
    for request in resources {
        request.await.unwrap();
    }
    for child in children {
        child.complete();
    }
    drop(grant);
    for original in [blocker, waiting] {
        original.owner.complete();
        original.business.release();
    }
    assert_eq!(control.snapshot().root_responsibilities, 0);
}

#[tokio::test]
async fn pending_resource_wait_retains_completed_scope_until_future_drop() {
    let control = control();
    let blocker = root(&control, WorkClass::Query);
    let authority = control.resources().unwrap();
    let memory = authority
        .reserve(&blocker.owner.scope(), 112, ResourceClass::Data)
        .unwrap();
    let parent = root(&control, WorkClass::MaterializedView);
    let query = child(&parent.owner.scope());
    let scope = query.scope();
    let mut waiting = Box::pin(authority.wait_for_capacity(
        &scope,
        1,
        ResourceClass::Data,
        Instant::now() + Duration::from_secs(30),
    ));
    assert!(poll(&mut waiting).is_pending());
    query.complete();
    parent.owner.complete();
    parent.business.release();
    let snapshot = control.snapshot();
    assert_eq!(snapshot.root_responsibilities, 2);
    let pending = snapshot
        .scopes
        .iter()
        .find(|node| node.id == scope.id())
        .unwrap();
    assert!(pending.own_completed);
    assert_eq!((pending.resource_waiters, pending.resource_holders), (1, 0));
    drop(waiting);
    let snapshot = control.snapshot();
    assert_eq!(
        (snapshot.root_responsibilities, snapshot.resource_waiters),
        (1, 0)
    );
    assert!(!snapshot.scopes.iter().any(|node| node.id == scope.id()));
    assert_eq!(authority.snapshot().held_bytes(), 112);
    drop(memory);
}

#[test]
fn result_observation_uses_original_authority_and_keeps_alias_retention_visible() {
    let first = WorkloadControl::try_new_counted(WorkloadConfig::default())
        .unwrap()
        .owner;
    let foreign = WorkloadControl::try_new_counted(WorkloadConfig::default())
        .unwrap()
        .owner;
    let capacity = first.result_handles();

    first.mark_ready().unwrap();
    foreign.mark_ready().unwrap();
    let work = first
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let other = foreign
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let observed = first.observation();
    assert_eq!(
        work.owner.scope().id(),
        other.owner.scope().id(),
        "local ids alone are not authority"
    );
    assert!(observed.observes_scope(&work.owner.scope()));
    assert!(!observed.observes_scope(&other.owner.scope()));
    let grant = capacity
        .try_acquire_closing(&work.owner.scope(), ResultClosingCut::OriginatingFailure)
        .unwrap();
    let alias = grant.retain_alias();
    assert_eq!(observed.result_capacity_snapshot(), capacity.snapshot());
    assert_eq!(observed.result_capacity_snapshot().held_positions[3], 1);
    assert_eq!(
        foreign
            .observation()
            .result_capacity_snapshot()
            .held_positions[3],
        0
    );
    drop(grant);
    assert_eq!(observed.result_capacity_snapshot().held_positions[3], 1);
    drop(alias);
    assert_eq!(observed.result_capacity_snapshot().held_positions, [0; 4]);
}

#[test]
fn tracked_children_and_unpolled_roots_are_released_by_their_real_owners() {
    let control = control();
    let work = root(&control, WorkClass::Query);
    let pending: Vec<_> = (0..64)
        .map(|_| {
            control
                .begin_query_root(WorkRequest::new(WorkClass::Query))
                .unwrap()
        })
        .collect();
    let children: Vec<_> = (0..64).map(|_| child(&work.owner.scope())).collect();
    let ongoing: Vec<_> = children
        .iter()
        .enumerate()
        .map(|(i, child)| {
            child
                .scope()
                .register_obligation(key(i as u8), ObligationKind::RunningWork)
                .unwrap()
        })
        .collect();
    assert_eq!(control.snapshot().obligations, 64);
    assert_eq!(control.snapshot().root_responsibilities, 65);
    for waiting in pending {
        waiting.owner.complete();
    }
    work.owner.cancel(CancellationReason::Requested);
    work.business.release();
    work.owner.complete();
    for child in children {
        assert!(matches!(
            child.scope().check(),
            Err(WorkError::Cancelled(_))
        ));
        child.complete();
    }
    assert_eq!(control.snapshot().root_responsibilities, 1);
    for entry in ongoing {
        assert!(entry.end_remote_tracking_unknown());
    }
    let final_state = control.snapshot();
    assert_eq!(
        final_state.obligation_endings.tracking_ended_remote_unknown,
        64
    );
    assert_eq!(final_state.root_responsibilities, 0);
}
