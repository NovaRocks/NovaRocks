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

//! Dynamic role registration, fair polling and actual output lifetimes.

use super::*;
use crate::{WorkClass, WorkRequest, WorkloadControl};
use std::sync::Mutex;

fn budget() -> NonZeroUsize {
    NonZeroUsize::new(1).unwrap()
}
fn controller() -> WorkloadControl {
    WorkloadControl::try_new_counted(Default::default())
        .unwrap()
        .owner
}

struct MountRejected<I, C = ()> {
    owner: WorkOwner,
    input: I,
    _context: C,
    error: WorkError,
}
impl<I, F: Future, M: Fn(WorkOwner, I) -> F> RolePollBank<I, F, M> {
    fn install(control: &mut WorkloadControl, role: usize, make: M) -> Result<Self, WorkError> {
        Self::install_with_context(control, role, make)
    }
    fn mount_owned(&mut self, owner: WorkOwner, input: I) -> Result<(), MountRejected<I>> {
        self.mount_owned_with_context(owner, input, ())
    }
}
impl<I, F: Future, M: Fn(WorkOwner, I) -> F, C> RolePollBank<I, F, M, C> {
    fn mount_owned_with_context(
        &mut self,
        owner: WorkOwner,
        input: I,
        context: C,
    ) -> Result<(), MountRejected<I, C>> {
        let mut owner = Some(owner);
        let mut input = Some(input);
        let mut context = Some(context);
        self.ingress()
            .unwrap()
            .try_mount_in(&mut owner, &mut input, &mut context)
            .finish()
            .map_err(|error| MountRejected {
                owner: owner.unwrap(),
                input: input.unwrap(),
                _context: context.unwrap(),
                error,
            })
    }
}
struct Input {
    ready: Arc<AtomicBool>,
    wake: Arc<Mutex<Option<Waker>>>,
}
fn new_input(ready: bool) -> Input {
    Input {
        ready: Arc::new(AtomicBool::new(ready)),
        wake: Arc::new(Mutex::new(None)),
    }
}
async fn run(owner: WorkOwner, input: Input) -> u8 {
    std::future::poll_fn(|cx| {
        if input.ready.load(Ordering::Acquire) {
            Poll::Ready(())
        } else {
            *input.wake.lock().unwrap() = Some(cx.waker().clone());
            Poll::Pending
        }
    })
    .await;
    owner.complete();
    7
}
fn new_root(control: &WorkloadControl) -> crate::scope::RootWork {
    control
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap()
}

#[tokio::test]
async fn bounded_round_robin_polls_a_ready_peer_while_the_first_future_is_pending() {
    let mut control = controller();
    let mut bank = RolePollBank::install(&mut control, 0, run).unwrap();
    control.mark_ready().unwrap();
    let first = new_root(&control);
    let second = new_root(&control);
    let blocked = new_input(false);
    let ready = Arc::clone(&blocked.ready);
    let wake = Arc::clone(&blocked.wake);
    first.business.release();
    second.business.release();
    bank.mount_owned(first.owner, blocked)
        .unwrap_or_else(|_| panic!("first mount"));
    bank.mount_owned(second.owner, new_input(true))
        .unwrap_or_else(|_| panic!("second mount"));
    assert!(
        bank.progress_turn(budget())
            .map(|turn| turn.into_parts().1)
            .is_none()
    );
    let PollCompletion::Ready(peer) = bank
        .progress_turn(budget())
        .map(|turn| turn.into_parts().1)
        .unwrap()
    else {
        panic!("ready peer must not wait for first");
    };
    assert_eq!(*peer.value(), 7);
    drop(peer);
    ready.store(true, Ordering::Release);
    wake.lock().unwrap().take().unwrap().wake();
    drop(
        bank.progress_turn(budget())
            .map(|turn| turn.into_parts().1)
            .unwrap(),
    );
    control.close_admission();
    assert!(control.inner.state.lock().unwrap().is_drained());
}

struct PanicOnce(AtomicBool);
impl Wake for PanicOnce {
    fn wake(self: Arc<Self>) {
        if self.0.swap(false, Ordering::AcqRel) {
            panic!("intentional post-mount progress wake panic");
        }
    }
}
#[tokio::test]
async fn post_state_wake_unwind_keeps_the_actual_owner_and_input_in_the_bank() {
    let mut control = controller();
    let mut bank = RolePollBank::install(&mut control, 0, run).unwrap();
    control.mark_ready().unwrap();
    let root = new_root(&control);
    root.business.release();
    let work = root.owner.scope().id();
    let wake = Waker::from(Arc::new(PanicOnce(AtomicBool::new(true))));
    let mut progress = Box::pin(control.wait_progress(control.progress_revision()));
    assert!(
        progress
            .as_mut()
            .poll(&mut Context::from_waker(&wake))
            .is_pending()
    );
    assert!(
        catch_unwind(AssertUnwindSafe(
            || bank.mount_owned(root.owner, new_input(true))
        ))
        .is_err()
    );
    drop(progress);
    assert_eq!(
        control.inner.state.lock().unwrap().nodes[&work].owner,
        crate::OwnerState::Active
    );
    let PollCompletion::Ready(output) = bank
        .progress_turn(NonZeroUsize::new(2).unwrap())
        .map(|turn| turn.into_parts().1)
        .unwrap()
    else {
        panic!("same retained input must run");
    };
    assert_eq!(*output.value(), 7);
    drop(output);
    control.close_admission();
    assert!(control.inner.state.lock().unwrap().is_drained());
}

#[tokio::test]
async fn foreign_owner_rejection_returns_the_same_unexecuted_owner_and_input() {
    let mut control = controller();
    let mut bank = RolePollBank::install(&mut control, 0, run).unwrap();
    control.mark_ready().unwrap();
    let foreign = WorkloadControl::try_new_counted(crate::WorkloadConfig::default())
        .unwrap()
        .owner;
    foreign.mark_ready().unwrap();
    let root = new_root(&foreign);
    let id = root.owner.scope().id();
    let original = new_input(false);
    let actual = Arc::clone(&original.ready);
    let rejected = match bank.mount_owned(root.owner, original) {
        Err(rejected) => rejected,
        Ok(()) => panic!("foreign owner must reject"),
    };
    assert_eq!(rejected.error, WorkError::Conflict);
    assert_eq!(rejected.owner.scope().id(), id);
    assert!(Arc::ptr_eq(&rejected.input.ready, &actual));
    root.business.release();
    rejected.owner.complete();
    drop(rejected.input);
    assert!(
        bank.progress_turn(budget())
            .map(|turn| turn.into_parts().1)
            .is_none()
    );
    assert!(foreign.inner.state.lock().unwrap().nodes.is_empty());
    control.close_admission();
    assert!(control.inner.state.lock().unwrap().is_drained());
}

struct ExitCheck {
    inner: Arc<Inner>,
    actual_drop: Arc<AtomicBool>,
}
impl Drop for ExitCheck {
    fn drop(&mut self) {
        self.actual_drop
            .store(self.inner.state.try_lock().is_ok(), Ordering::Release);
    }
}
struct FailureInput {
    panic: bool,
    exit: ExitCheck,
}
async fn run_failure(owner: WorkOwner, input: FailureInput) -> u8 {
    let _exit = input.exit;
    owner.complete();
    if input.panic {
        panic!("intentional isolated role poll panic");
    }
    9
}
#[tokio::test]
async fn poll_panic_clears_the_real_frame_outside_state_and_preserves_peer_progress() {
    let mut control = controller();
    let mut bank = RolePollBank::install(&mut control, 0, run_failure).unwrap();
    control.mark_ready().unwrap();
    let first = new_root(&control);
    let peer = new_root(&control);
    let work = first.owner.scope().id();
    let first_exit = Arc::new(AtomicBool::new(false));
    let peer_exit = Arc::new(AtomicBool::new(false));
    first.business.release();
    peer.business.release();
    bank.mount_owned(
        first.owner,
        FailureInput {
            panic: true,
            exit: ExitCheck {
                inner: Arc::clone(&control.inner),
                actual_drop: Arc::clone(&first_exit),
            },
        },
    )
    .unwrap_or_else(|_| panic!("first mount"));
    bank.mount_owned(
        peer.owner,
        FailureInput {
            panic: false,
            exit: ExitCheck {
                inner: Arc::clone(&control.inner),
                actual_drop: Arc::clone(&peer_exit),
            },
        },
    )
    .unwrap_or_else(|_| panic!("peer mount"));
    let PollCompletion::Panicked(failed) = bank
        .progress_turn(budget())
        .map(|turn| turn.into_parts().1)
        .unwrap()
    else {
        panic!("panic must be an isolated completion");
    };
    assert!(
        first_exit.load(Ordering::Acquire),
        "actual frame fields exit outside State"
    );
    assert!(control.inner.state.lock().unwrap().nodes[&work].completed);
    let PollCompletion::Ready(healthy) = bank
        .progress_turn(budget())
        .map(|turn| turn.into_parts().1)
        .unwrap()
    else {
        panic!("healthy peer still progresses");
    };
    assert_eq!(*healthy.value(), 9);
    assert!(peer_exit.load(Ordering::Acquire));
    drop((failed, healthy));
    control.close_admission();
    assert!(control.inner.state.lock().unwrap().is_drained());
}

#[tokio::test]
async fn factory_panic_does_not_destroy_an_owner_already_received_by_its_stable_holder() {
    let held = Arc::new(Mutex::new(None::<WorkOwner>));
    let receiver = Arc::clone(&held);
    let make = move |owner: WorkOwner, (): ()| -> std::future::Ready<()> {
        *receiver.lock().unwrap() = Some(owner);
        panic!("intentional role factory panic after original owner handoff");
    };
    let mut control = controller();
    let mut bank = RolePollBank::install(&mut control, 0, make).unwrap();
    control.mark_ready().unwrap();
    for _ in 0..2 {
        let root = new_root(&control);
        let work = root.owner.scope().id();
        root.business.release();
        bank.mount_owned(root.owner, ())
            .unwrap_or_else(|_| panic!("original mount"));
        let PollCompletion::Panicked(failed) = bank
            .progress_turn(budget())
            .map(|turn| turn.into_parts().1)
            .unwrap()
        else {
            panic!("factory panic must be isolated");
        };
        assert_eq!(
            failed.value().primary().downcast_ref::<&'static str>(),
            Some(&"intentional role factory panic after original owner handoff")
        );
        assert!(failed.value().cleanup().is_none());
        assert!(failed.value().output().is_none());
        assert_eq!(held.lock().unwrap().as_ref().unwrap().scope().id(), work);
        assert_eq!(
            control.inner.state.lock().unwrap().nodes[&work].owner,
            crate::OwnerState::Active
        );
        let owner = held.lock().unwrap().take().unwrap();
        owner.complete();
        assert!(
            control
                .inner
                .state
                .lock()
                .unwrap()
                .nodes
                .contains_key(&work),
            "original footer is still actual custody"
        );
        drop(failed);
    }
    control.close_admission();
    assert!(control.inner.state.lock().unwrap().is_drained());
}

#[tokio::test]
async fn dropping_a_mounted_bank_preserves_orphaned_work_until_the_original_owner_recovers_it() {
    let called = Arc::new(AtomicBool::new(false));
    let actual_called = Arc::clone(&called);
    let make = move |owner, input| {
        actual_called.store(true, Ordering::Release);
        run(owner, input)
    };
    let mut control = controller();
    let mut bank = RolePollBank::install(&mut control, 0, make).unwrap();
    let bank_observer = bank.retirement_observer();
    control.mark_ready().unwrap();
    let root = new_root(&control);
    let work = root.owner.scope().id();
    let observer = root.owner.retirement_observer().unwrap();
    root.business.release();
    bank.mount_owned(root.owner, new_input(true))
        .unwrap_or_else(|_| panic!("original mount"));
    // Leave the actual owner in the unpolled input cell, then destroy the bank.
    assert!(
        bank.positions
            .values()
            .all(|position| position.frame.is_none())
    );
    drop(bank);
    assert!(
        !called.load(Ordering::Acquire),
        "unpolled teardown never constructs F"
    );
    {
        let state = control.inner.state.lock().unwrap();
        assert_eq!(state.nodes[&work].owner, crate::OwnerState::Orphaned);
        assert!(!state.nodes[&work].completed);
    }
    assert_eq!(bank_observer.is_reclaimed(), Ok(true));
    assert_eq!(observer.is_reclaimed(), Ok(false));
    control.adopt(work).unwrap().complete();
    assert_eq!(observer.is_reclaimed(), Ok(true));
    control.close_admission();
    assert!(control.inner.state.lock().unwrap().is_drained());
}

#[tokio::test]
async fn coalesced_burst_remains_ready_after_the_notification_is_consumed() {
    let mut control = controller();
    let mut bank = RolePollBank::install(&mut control, 0, run).unwrap();
    control.mark_ready().unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    assert!(bank.poll_ready(&mut cx).is_pending());
    for _ in 0..3 {
        let root = new_root(&control);
        root.business.release();
        bank.mount_owned(root.owner, new_input(true))
            .unwrap_or_else(|_| panic!("original mount"));
    }
    // Consume the actual coalesced event and replace its one owned wait frame.
    // Queue readiness must remain independently visible without another wake.
    assert!(bank.waiter.as_mut().poll(&mut cx).is_ready());
    bank.waiter
        .as_mut()
        .set(Arc::clone(&bank.changed).notified_owned());
    for _ in 0..3 {
        assert!(bank.poll_ready(&mut cx).is_ready());
        drop(
            bank.progress_turn(budget())
                .map(|turn| turn.into_parts().1)
                .expect("remaining original queued role"),
        );
    }
    assert!(bank.ready.is_empty());
}

struct SelfWakeInput {
    pending_polls: usize,
    wake_on_ready: bool,
    order: Arc<Mutex<Vec<WorkId>>>,
}
struct SelfWakeRole {
    owner: Option<WorkOwner>,
    input: SelfWakeInput,
}
fn make_self_wake(owner: WorkOwner, input: SelfWakeInput) -> SelfWakeRole {
    SelfWakeRole {
        owner: Some(owner),
        input,
    }
}
impl Future for SelfWakeRole {
    type Output = WorkId;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<WorkId> {
        let work = self.owner.as_ref().unwrap().scope().id();
        self.input.order.lock().unwrap().push(work);
        if self.input.pending_polls > 0 {
            self.input.pending_polls -= 1;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        if self.input.wake_on_ready {
            cx.waker().wake_by_ref();
        }
        self.owner.take().unwrap().complete();
        Poll::Ready(work)
    }
}

#[tokio::test]
async fn self_wake_requeues_at_the_tail_before_pending_and_preserves_peer_turns() {
    let mut control = controller();
    let mut bank = RolePollBank::install(&mut control, 0, make_self_wake).unwrap();
    control.mark_ready().unwrap();
    let order = Arc::new(Mutex::new(Vec::new()));
    let hot = new_root(&control);
    let peer = new_root(&control);
    let hot_id = hot.owner.scope().id();
    let peer_id = peer.owner.scope().id();
    hot.business.release();
    peer.business.release();
    bank.mount_owned(
        hot.owner,
        SelfWakeInput {
            pending_polls: 2,
            wake_on_ready: false,
            order: Arc::clone(&order),
        },
    )
    .unwrap_or_else(|_| panic!("original hot mount"));
    bank.mount_owned(
        peer.owner,
        SelfWakeInput {
            pending_polls: 0,
            wake_on_ready: false,
            order: Arc::clone(&order),
        },
    )
    .unwrap_or_else(|_| panic!("original peer mount"));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
        bank.progress_turn(budget())
            .map(|turn| turn.into_parts().1)
            .is_none()
    );
    assert!(bank.poll_ready(&mut cx).is_ready());
    let PollCompletion::Ready(peer) = bank
        .progress_turn(budget())
        .map(|turn| turn.into_parts().1)
        .unwrap()
    else {
        panic!("peer completion")
    };
    assert_eq!(*peer.value(), peer_id);
    drop(peer);
    assert_eq!(*order.lock().unwrap(), [hot_id, peer_id]);
    assert!(
        bank.progress_turn(budget())
            .map(|turn| turn.into_parts().1)
            .is_none()
    );
    assert!(bank.poll_ready(&mut cx).is_ready());
    drop(
        bank.progress_turn(budget())
            .map(|turn| turn.into_parts().1)
            .unwrap(),
    );
    assert_eq!(*order.lock().unwrap(), [hot_id, peer_id, hot_id, hot_id]);
}

#[tokio::test]
async fn root_drain_keeps_the_admitted_owner_mountable_until_its_actual_exit() {
    let mut control = controller();
    let mut bank = RolePollBank::install(&mut control, 0, run).unwrap();
    control.mark_ready().unwrap();
    let root = new_root(&control);
    control.close_root_admission();
    root.business.release();
    bank.mount_owned(root.owner, new_input(true))
        .unwrap_or_else(|_| panic!("admitted owner retains its original role"));
    assert!(
        bank.poll_ready(&mut Context::from_waker(Waker::noop()))
            .is_ready()
    );
    let output = bank
        .progress_turn(budget())
        .map(|turn| turn.into_parts().1)
        .expect("original admitted role ran");
    assert_eq!(control.snapshot().root_responsibilities, 1);
    drop(output);
    assert_eq!(control.snapshot().root_responsibilities, 0);
    drop(bank);
    control.close_admission();
    assert!(control.inner.state.lock().unwrap().is_drained());
}

#[tokio::test]
async fn closed_bank_mount_returns_the_original_owner_and_input_without_queueing() {
    let mut control = controller();
    let mut bank = RolePollBank::install(&mut control, 0, run).unwrap();
    control.mark_ready().unwrap();
    let root = new_root(&control);
    let work = root.owner.scope().id();
    let input = new_input(true);
    let original = Arc::clone(&input.ready);
    control.close_admission();
    let rejected = bank
        .mount_owned(root.owner, input)
        .expect_err("closed mount refusal");
    assert_eq!(rejected.error, WorkError::Closed);
    assert_eq!(rejected.owner.scope().id(), work);
    assert!(Arc::ptr_eq(&rejected.input.ready, &original));
    assert!(bank.ready.is_empty());
    rejected.owner.complete();
    root.business.release();
}

#[tokio::test]
async fn closed_mount_refusal_never_calls_unrelated_waiter_wakes() {
    let mut control = controller();
    let mut bank = RolePollBank::install(&mut control, 0, run).unwrap();
    control.mark_ready().unwrap();
    let root = new_root(&control);
    let work = root.owner.scope().id();
    let slot = control.inner.state.lock().unwrap().nodes[&work].cancellation;
    control.close_admission();
    let panic = Arc::new(PanicOnce(AtomicBool::new(true)));
    let waker = Waker::from(Arc::clone(&panic));
    let mut cx = Context::from_waker(&waker);
    assert!(bank.poll_ready(&mut cx).is_pending());
    let mut progress = Box::pin(control.wait_progress(control.progress_revision()));
    assert!(progress.as_mut().poll(&mut cx).is_pending());
    let attempt = catch_unwind(AssertUnwindSafe(|| {
        bank.mount_owned(root.owner, new_input(true))
    }));
    let panicked = attempt.is_err();
    // Failure cleanup uses the real retained owner if this regression fires.
    // It does not hide the final assertion or reconstruct authority from an ID.
    panic.0.store(false, Ordering::Release);
    drop(progress);
    let owner = match attempt {
        Ok(Err(rejected)) => {
            assert_eq!(rejected.error, WorkError::Closed);
            assert_eq!(rejected.owner.scope().id(), work);
            rejected.owner
        }
        Err(_) => {
            bank.shared
                .inputs
                .lock()
                .unwrap()
                .remove(&slot)
                .expect("stranded original owner")
                .owner
        }
        Ok(Ok(())) => panic!("closed mount must refuse"),
    };
    owner.complete();
    root.business.release();
    assert!(
        !panicked,
        "an unpublished refusal must return before any notification callback"
    );
    assert!(bank.ready.is_empty());
}

struct TrackedRolePanic {
    stage: &'static str,
    inner: Arc<Inner>,
    drops: Arc<std::sync::atomic::AtomicUsize>,
}
impl Drop for TrackedRolePanic {
    fn drop(&mut self) {
        assert!(
            self.inner.state.try_lock().is_ok(),
            "original panic exits outside State"
        );
        self.drops.fetch_add(1, Ordering::AcqRel);
    }
}
struct TrackedRoleOutput {
    inner: Arc<Inner>,
    drops: Arc<std::sync::atomic::AtomicUsize>,
}
impl Drop for TrackedRoleOutput {
    fn drop(&mut self) {
        assert!(
            self.inner.state.try_lock().is_ok(),
            "original output exits outside State"
        );
        self.drops.fetch_add(1, Ordering::AcqRel);
    }
}
struct TrackedFailureInput {
    poll_panics: bool,
    cleanup_panics: bool,
    inner: Arc<Inner>,
    poll_drops: Arc<std::sync::atomic::AtomicUsize>,
    cleanup_drops: Arc<std::sync::atomic::AtomicUsize>,
    output_drops: Arc<std::sync::atomic::AtomicUsize>,
}
struct TrackedFailureRole {
    owner: Option<WorkOwner>,
    input: TrackedFailureInput,
}
fn make_tracked_failure(owner: WorkOwner, input: TrackedFailureInput) -> TrackedFailureRole {
    TrackedFailureRole {
        owner: Some(owner),
        input,
    }
}
impl Future for TrackedFailureRole {
    type Output = TrackedRoleOutput;
    fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
        self.owner.take().unwrap().complete();
        if self.input.poll_panics {
            std::panic::panic_any(TrackedRolePanic {
                stage: "poll",
                inner: Arc::clone(&self.input.inner),
                drops: Arc::clone(&self.input.poll_drops),
            });
        }
        Poll::Ready(TrackedRoleOutput {
            inner: Arc::clone(&self.input.inner),
            drops: Arc::clone(&self.input.output_drops),
        })
    }
}
impl Drop for TrackedFailureRole {
    fn drop(&mut self) {
        if self.input.cleanup_panics {
            std::panic::panic_any(TrackedRolePanic {
                stage: "cleanup",
                inner: Arc::clone(&self.input.inner),
                drops: Arc::clone(&self.input.cleanup_drops),
            });
        }
    }
}

#[tokio::test]
async fn original_poll_and_cleanup_causes_and_ready_output_keep_the_same_footer() {
    use std::sync::atomic::AtomicUsize;
    for poll_panics in [true, false] {
        let mut control = controller();
        let mut bank = RolePollBank::install(&mut control, 0, make_tracked_failure).unwrap();
        control.mark_ready().unwrap();
        let failed = new_root(&control);
        let observer = failed.owner.retirement_observer().unwrap();
        let peer = new_root(&control);
        let poll_drops = Arc::new(AtomicUsize::new(0));
        let cleanup_drops = Arc::new(AtomicUsize::new(0));
        let output_drops = Arc::new(AtomicUsize::new(0));
        let input = |poll_panics, cleanup_panics| TrackedFailureInput {
            poll_panics,
            cleanup_panics,
            inner: Arc::clone(&control.inner),
            poll_drops: Arc::clone(&poll_drops),
            cleanup_drops: Arc::clone(&cleanup_drops),
            output_drops: Arc::clone(&output_drops),
        };
        failed.business.release();
        peer.business.release();
        bank.mount_owned(failed.owner, input(poll_panics, true))
            .unwrap_or_else(|_| panic!("original failed role"));
        bank.mount_owned(peer.owner, input(false, false))
            .unwrap_or_else(|_| panic!("original peer"));
        let PollCompletion::Panicked(failed) = bank
            .progress_turn(budget())
            .map(|turn| turn.into_parts().1)
            .unwrap()
        else {
            panic!("original failure packet")
        };
        let packet = failed.value();
        let primary = packet.primary().downcast_ref::<TrackedRolePanic>().unwrap();
        assert_eq!(primary.stage, if poll_panics { "poll" } else { "cleanup" });
        if poll_panics {
            assert_eq!(
                packet
                    .cleanup()
                    .unwrap()
                    .downcast_ref::<TrackedRolePanic>()
                    .unwrap()
                    .stage,
                "cleanup"
            );
            assert!(packet.output().is_none());
        } else {
            assert!(packet.cleanup().is_none());
            assert!(
                packet.output().is_some(),
                "Ready output survives its frame's failing destructor"
            );
        }
        assert_eq!(poll_drops.load(Ordering::Acquire), 0);
        assert_eq!(cleanup_drops.load(Ordering::Acquire), 0);
        assert_eq!(output_drops.load(Ordering::Acquire), 0);
        let PollCompletion::Ready(peer) = bank
            .progress_turn(budget())
            .map(|turn| turn.into_parts().1)
            .unwrap()
        else {
            panic!("peer still runs")
        };
        drop(peer);
        assert_eq!(output_drops.load(Ordering::Acquire), 1);
        assert_eq!(
            observer.is_reclaimed(),
            Ok(false),
            "original packet still owns the footer"
        );
        drop(failed);
        assert_eq!(poll_drops.load(Ordering::Acquire), usize::from(poll_panics));
        assert_eq!(cleanup_drops.load(Ordering::Acquire), 1);
        assert_eq!(
            output_drops.load(Ordering::Acquire),
            if poll_panics { 1 } else { 2 }
        );
        control.close_admission();
        assert_eq!(observer.is_reclaimed(), Ok(true));
        assert!(control.inner.state.lock().unwrap().is_drained());
    }
}

struct IngressSources {
    owner: Option<WorkOwner>,
    input: Option<Input>,
}
struct IngressCallbackWake {
    sources: Weak<Mutex<IngressSources>>,
    shared: Weak<SharedIngress<Input>>,
    inner: Weak<Inner>,
    calls: std::sync::atomic::AtomicUsize,
    panic_once: AtomicBool,
}
impl Wake for IngressCallbackWake {
    fn wake(self: Arc<Self>) {
        assert!(self.sources.upgrade().unwrap().try_lock().is_ok());
        assert!(self.inner.upgrade().unwrap().state.try_lock().is_ok());
        if let Some(shared) = self.shared.upgrade() {
            assert!(shared.inputs.try_lock().is_ok());
            assert!(shared.ready.lock_is_available());
        }
        self.calls.fetch_add(1, Ordering::AcqRel);
        if self.panic_once.swap(false, Ordering::AcqRel) {
            panic!("intentional original ingress sender-tail callback failure");
        }
    }
}

#[tokio::test]
async fn synchronous_ingress_moves_original_sources_before_unlocked_notifications() {
    use std::future::Future;
    let mut control = controller();
    let mut bank = RolePollBank::install(&mut control, 0, run).unwrap();
    let port = bank.ingress().unwrap();
    let producer = port.clone();
    control.mark_ready().unwrap();
    let root = new_root(&control);
    let work = root.owner.scope().id();
    let input = new_input(true);
    let original = Arc::clone(&input.ready);
    root.business.release();
    let sources = Arc::new(Mutex::new(IngressSources {
        owner: Some(root.owner),
        input: Some(input),
    }));
    let wake = Arc::new(IngressCallbackWake {
        sources: Arc::downgrade(&sources),
        shared: Arc::downgrade(&bank.shared),
        inner: Arc::downgrade(&control.inner),
        calls: std::sync::atomic::AtomicUsize::new(0),
        panic_once: AtomicBool::new(false),
    });
    let waker = Waker::from(Arc::clone(&wake));
    let mut progress = Box::pin(control.wait_progress(control.progress_revision()));
    assert!(
        progress
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    let attempt = {
        let mut sources = sources.lock().unwrap();
        let IngressSources { owner, input } = &mut *sources;
        let attempt = producer.try_mount_in(owner, input, &mut Some(()));
        assert_eq!(attempt.result(), &Ok(()));
        assert!(owner.is_none() && input.is_none());
        assert_eq!(wake.calls.load(Ordering::Acquire), 0);
        attempt
    };
    let slot = control.inner.state.lock().unwrap().nodes[&work].cancellation;
    {
        let inputs = bank.shared.inputs.lock().unwrap();
        let mounted = inputs.get(&slot).unwrap();
        assert_eq!(mounted.owner.scope().id(), work);
        assert!(Arc::ptr_eq(&mounted.input.ready, &original));
    }
    drop(producer);
    attempt.finish().unwrap();
    assert!(wake.calls.load(Ordering::Acquire) > 0);
    drop(progress);
    assert!(
        bank.positions
            .values()
            .all(|position| position.frame.is_none())
    );
    let PollCompletion::Ready(output) = bank
        .progress_turn(budget())
        .map(|turn| turn.into_parts().1)
        .unwrap()
    else {
        panic!("original factory must run");
    };
    assert_eq!(*output.value(), 7);
    drop(output);
    assert!(
        !control
            .inner
            .state
            .lock()
            .unwrap()
            .nodes
            .contains_key(&work)
    );
}

#[tokio::test]
async fn dropping_a_successful_sender_wakes_the_waiting_root_and_preserves_input_on_panic() {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    for panic_callback in [false, true] {
        let mut control = controller();
        let mut bank = RolePollBank::install(&mut control, 0, run).unwrap();
        let port = bank.ingress().unwrap();
        control.mark_ready().unwrap();
        let root = new_root(&control);
        let work = root.owner.scope().id();
        let input = new_input(true);
        let original = Arc::clone(&input.ready);
        root.business.release();
        let sources = Arc::new(Mutex::new(IngressSources {
            owner: Some(root.owner),
            input: Some(input),
        }));
        let wake = Arc::new(IngressCallbackWake {
            sources: Arc::downgrade(&sources),
            shared: Arc::downgrade(&bank.shared),
            inner: Arc::downgrade(&control.inner),
            calls: std::sync::atomic::AtomicUsize::new(0),
            panic_once: AtomicBool::new(panic_callback),
        });
        let waker = Waker::from(Arc::clone(&wake));
        assert!(
            bank.poll_ready(&mut Context::from_waker(&waker))
                .is_pending()
        );
        let attempt = {
            let mut sources = sources.lock().unwrap();
            let IngressSources { owner, input } = &mut *sources;
            let attempt = port.try_mount_in(owner, input, &mut Some(()));
            assert_eq!(attempt.result(), &Ok(()));
            assert!(owner.is_none() && input.is_none());
            assert_eq!(wake.calls.load(Ordering::Acquire), 0);
            attempt
        };
        // No finish or bank teardown supplies the missing notification.
        assert_eq!(
            catch_unwind(AssertUnwindSafe(|| drop(attempt))).is_err(),
            panic_callback
        );
        assert_eq!(wake.calls.load(Ordering::Acquire), 1);
        let slot = control.inner.state.lock().unwrap().nodes[&work].cancellation;
        {
            let inputs = bank.shared.inputs.lock().unwrap();
            let mounted = inputs.get(&slot).unwrap();
            assert_eq!(mounted.owner.scope().id(), work);
            assert!(Arc::ptr_eq(&mounted.input.ready, &original));
        }
        assert!(bank.poll_ready(&mut Context::from_waker(&waker)).is_ready());
        let PollCompletion::Ready(output) = bank
            .progress_turn(budget())
            .map(|turn| turn.into_parts().1)
            .unwrap()
        else {
            panic!("accepted input must run through its original factory");
        };
        assert_eq!(*output.value(), 7);
        drop(output);
        assert!(control.inner.state.lock().unwrap().nodes.is_empty());
    }
}

#[tokio::test]
async fn refused_sender_tail_exits_after_external_source_unlock_even_if_it_panics() {
    use std::{
        future::Future,
        panic::{AssertUnwindSafe, catch_unwind},
    };
    let mut control = controller();
    let bank = RolePollBank::install(&mut control, 0, run).unwrap();
    let port = bank.ingress().unwrap();
    let observer = bank.retirement_observer();
    control.mark_ready().unwrap();
    let root = new_root(&control);
    let work = root.owner.scope().id();
    let input = new_input(true);
    let original = Arc::clone(&input.ready);
    root.business.release();
    let sources = Arc::new(Mutex::new(IngressSources {
        owner: Some(root.owner),
        input: Some(input),
    }));
    bank.stop_ingress();
    let wake = Arc::new(IngressCallbackWake {
        sources: Arc::downgrade(&sources),
        shared: Arc::downgrade(&bank.shared),
        inner: Arc::downgrade(&control.inner),
        calls: std::sync::atomic::AtomicUsize::new(0),
        panic_once: AtomicBool::new(true),
    });
    let waker = Waker::from(Arc::clone(&wake));
    let mut progress = Box::pin(control.wait_progress(control.progress_revision()));
    assert!(
        progress
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    let attempt = {
        let mut sources = sources.lock().unwrap();
        let IngressSources { owner, input } = &mut *sources;
        let attempt = port.try_mount_in(owner, input, &mut Some(()));
        assert_eq!(attempt.result(), &Err(WorkError::Closed));
        assert!(owner.is_some() && input.is_some());
        drop(bank);
        assert_eq!(
            observer.is_reclaimed(),
            Ok(false),
            "the original sender still retains late registration"
        );
        assert_eq!(wake.calls.load(Ordering::Acquire), 0);
        attempt
    };
    assert!(catch_unwind(AssertUnwindSafe(|| attempt.finish())).is_err());
    drop(progress);
    let mut sources = sources.lock().unwrap();
    assert_eq!(sources.owner.as_ref().unwrap().scope().id(), work);
    assert!(Arc::ptr_eq(
        &sources.input.as_ref().unwrap().ready,
        &original
    ));
    sources.owner.take().unwrap().complete();
    drop(sources);
    assert_eq!(observer.is_reclaimed(), Ok(true));
}

#[tokio::test]
async fn accepted_unpolled_input_survives_root_exit_until_original_sender_exits() {
    let called = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&called);
    let make = move |owner: WorkOwner, input: Input| {
        seen.store(true, Ordering::Release);
        run(owner, input)
    };
    let mut control = controller();
    let bank = RolePollBank::install(&mut control, 0, make).unwrap();
    let port = bank.ingress().unwrap();
    let observer = bank.retirement_observer();
    control.mark_ready().unwrap();
    let root = new_root(&control);
    let work = root.owner.scope().id();
    root.business.release();
    let mut owner = Some(root.owner);
    let mut input = Some(new_input(true));
    let attempt = port.try_mount_in(&mut owner, &mut input, &mut Some(()));
    assert_eq!(attempt.result(), &Ok(()));
    drop(bank);
    assert_eq!(observer.is_reclaimed(), Ok(false));
    assert!(!called.load(Ordering::Acquire));
    assert_eq!(
        control.inner.state.lock().unwrap().nodes[&work].owner,
        crate::OwnerState::Active
    );
    attempt.finish().unwrap();
    assert!(!called.load(Ordering::Acquire));
    assert_eq!(observer.is_reclaimed(), Ok(true));
    assert_eq!(
        control.inner.state.lock().unwrap().nodes[&work].owner,
        crate::OwnerState::Orphaned
    );
    control
        .adopt(work)
        .unwrap()
        .complete_after_terminal_cancel_settled();
}

#[tokio::test]
async fn stopping_is_idempotent_and_drains_only_previously_accepted_inputs() {
    let mut control = controller();
    let mut bank = RolePollBank::install(&mut control, 0, run).unwrap();
    let port = bank.ingress().unwrap();
    control.mark_ready().unwrap();
    let root = new_root(&control);
    root.business.release();
    let mut owner = Some(root.owner);
    let mut input = Some(new_input(true));
    port.try_mount_in(&mut owner, &mut input, &mut Some(()))
        .finish()
        .unwrap();
    bank.stop_ingress();
    let revision = control.progress_revision();
    bank.stop_ingress();
    assert_eq!(control.progress_revision(), revision);
    let PollCompletion::Ready(output) = bank
        .progress_turn(budget())
        .map(|turn| turn.into_parts().1)
        .unwrap()
    else {
        panic!("accepted input must drain after stop");
    };
    assert_eq!(*output.value(), 7);
    drop(output);
    assert!(control.inner.state.lock().unwrap().nodes.is_empty());
    drop(bank);
}

#[tokio::test]
async fn stopped_bank_observes_its_sources_without_waiting_for_delivered_footer() {
    let mut control = controller();
    let mut bank = RolePollBank::install(&mut control, 0, run).unwrap();
    let retired = bank.retirement_observer();
    let ingress = bank.ingress().unwrap();
    control.mark_ready().unwrap();
    let root = new_root(&control);
    root.business.release();
    let pending = new_input(false);
    let ready = Arc::clone(&pending.ready);
    let saved_waker = Arc::clone(&pending.wake);
    let mut owner = Some(root.owner);
    let mut input = Some(pending);
    ingress
        .try_mount_in(&mut owner, &mut input, &mut Some(()))
        .finish()
        .unwrap();

    assert_eq!(
        bank.has_owned_sources_after_stop(),
        Err(WorkError::NotReady)
    );
    bank.stop_ingress();
    assert_eq!(
        bank.has_owned_sources_after_stop(),
        Ok(true),
        "queued original input"
    );
    assert!(
        bank.progress_turn(budget())
            .map(|turn| turn.into_parts().1)
            .is_none()
    );
    assert_eq!(
        bank.has_owned_sources_after_stop(),
        Ok(true),
        "original pending frame"
    );
    ready.store(true, Ordering::Release);
    saved_waker.lock().unwrap().take().unwrap().wake();
    let PollCompletion::Ready(output) = bank
        .progress_turn(budget())
        .map(|turn| turn.into_parts().1)
        .unwrap()
    else {
        panic!("original frame must finish");
    };
    assert_eq!(*output.value(), 7);
    assert_eq!(
        bank.has_owned_sources_after_stop(),
        Ok(false),
        "external output owns its original footer, not a bank-owned source"
    );
    drop(bank);
    assert_eq!(
        retired.is_reclaimed(),
        Ok(false),
        "output is still held by receiver"
    );
    drop(output);
    assert_eq!(retired.is_reclaimed(), Ok(true));
}

#[tokio::test]
async fn a_delayed_waker_cannot_poll_another_work_or_hold_the_original_owner() {
    let mut control = controller();
    let mut bank = RolePollBank::install(&mut control, 0, run).unwrap();
    control.mark_ready().unwrap();
    let root = new_root(&control);
    root.business.release();
    let retired = root.owner.retirement_observer().unwrap();
    let input = new_input(false);
    let wake = input.wake.clone();
    let ready = input.ready.clone();
    bank.mount_owned(root.owner, input)
        .unwrap_or_else(|_| panic!("original mount"));
    assert!(bank.progress_turn(budget()).is_none());
    let saved = wake.lock().unwrap().take().unwrap();
    ready.store(true, Ordering::Release);
    saved.wake_by_ref();
    let output = bank.progress_turn(budget()).unwrap();
    assert!(!retired.is_reclaimed().unwrap());
    drop(output);
    assert!(retired.is_reclaimed().unwrap());
    saved.wake();
    let next = new_root(&control);
    next.business.release();
    bank.mount_owned(next.owner, new_input(true))
        .unwrap_or_else(|_| panic!("next mount"));
    assert!(bank.progress_turn(budget()).is_none());
    assert!(bank.progress_turn(budget()).is_some());
    assert!(bank.positions.is_empty());
}
mod context;
