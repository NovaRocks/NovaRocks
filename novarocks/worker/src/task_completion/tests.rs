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

//! These tests observe exact completion slot retention and the internal ready channel.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use novarocks_cluster_types::UniqueId;
use novarocks_execution::runtime::task::{LocalTaskOutcome, LocalTaskTerminalFact};
use novarocks_execution_types::task_execution::identity::TaskIdentity;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};

use super::TaskCompletionSupervisor;

fn test_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_time()
        .build()
        .expect("completion test runtime")
}

fn identity(query: i64, task: u32) -> TaskIdentity {
    TaskIdentity::new(
        QueryExecutionId::new(
            QueryId::new(query, query + 1),
            AttemptId::new(1).expect("nonzero attempt"),
        )
        .expect("nonzero query"),
        StageId::new(1).expect("nonzero stage"),
        TaskId::new(task).expect("nonzero task"),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}

fn terminal(identity: TaskIdentity, fragment: UniqueId) -> LocalTaskTerminalFact {
    LocalTaskTerminalFact::new(
        identity.query_execution_id().query_id(),
        fragment,
        LocalTaskOutcome::Succeeded,
        None,
    )
}

fn wait_for_count(count: &AtomicUsize, expected: usize) {
    let deadline = Instant::now() + Duration::from_secs(1);
    while count.load(Ordering::Acquire) != expected && Instant::now() < deadline {
        std::thread::yield_now();
    }
    assert_eq!(count.load(Ordering::Acquire), expected);
}

fn injected_owner_failure() {
    panic!("injected completion owner panic");
}

#[test]
fn completion_before_creation_commit_is_delivered_once_after_commit() {
    let runtime = test_runtime();
    let supervisor = TaskCompletionSupervisor::start(runtime.handle().clone());
    let identity = identity(91_001, 1);
    let fragment = UniqueId::new(91_003, 91_004);
    let completions = Arc::new(AtomicUsize::new(0));
    let action_completions = Arc::clone(&completions);
    let signal = supervisor
        .reserve(
            identity,
            fragment,
            Box::new(move |_| {
                action_completions.fetch_add(1, Ordering::Release);
            }),
        )
        .expect("reserve exact slot");

    signal.publish(terminal(identity, fragment));
    signal.publish(terminal(identity, fragment));
    std::thread::sleep(Duration::from_millis(10));
    assert_eq!(completions.load(Ordering::Acquire), 0);

    signal.commit_creation();
    signal.commit_creation();
    wait_for_count(&completions, 1);
    signal.publish(terminal(identity, fragment));
    assert_eq!(completions.load(Ordering::Acquire), 1);
    supervisor.shutdown().expect("completion owner drains");
}

#[test]
fn queued_completions_follow_original_tasks_when_more_than_two_are_live() {
    let runtime = test_runtime();
    let supervisor = TaskCompletionSupervisor::start(runtime.handle().clone());
    let completed = Arc::new(AtomicUsize::new(0));
    let reservations = (1..=8)
        .map(|id| {
            let task = identity(92_001, id);
            let fragment = UniqueId::new(92_003, i64::from(id));
            let completed = Arc::clone(&completed);
            let signal = supervisor
                .reserve(
                    task,
                    fragment,
                    Box::new(move |_| {
                        completed.fetch_add(1, Ordering::Release);
                    }),
                )
                .expect("every distinct task may hold its original completion");
            (task, fragment, signal)
        })
        .collect::<Vec<_>>();
    assert_eq!(supervisor.shared.state.lock().unwrap().slots.len(), 8);
    for (task, fragment, signal) in reservations {
        assert!(matches!(
            supervisor.reserve(task, fragment, Box::new(|_| {})).err().unwrap(),
            super::CompletionReservationError::Duplicate(actual) if actual == task
        ));
        signal.commit_creation();
        signal.publish(terminal(task, fragment));
    }
    supervisor
        .shutdown()
        .expect("all original completions drain");
    assert_eq!(completed.load(Ordering::Acquire), 8);
}

fn wait_for_unresolved(supervisor: &TaskCompletionSupervisor, task: TaskIdentity) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while supervisor.shared.state.lock().unwrap().slots[&task].phase
        != super::CompletionPhase::Unresolved
    {
        assert!(Instant::now() < deadline, "completion did not park");
        std::thread::yield_now();
    }
}

#[test]
fn action_panic_is_slot_local_and_does_not_run_later_steps() {
    let runtime = test_runtime();
    let supervisor = TaskCompletionSupervisor::start(runtime.handle().clone());
    let identity = identity(93_001, 1);
    let fragment = UniqueId::new(93_003, 93_004);
    let actual_stop = Arc::new(AtomicUsize::new(0));
    let converged = Arc::new(AtomicUsize::new(0));
    let action_actual_stop = Arc::clone(&actual_stop);
    let action_converged = Arc::clone(&converged);
    let signal = supervisor
        .reserve(
            identity,
            fragment,
            Box::new(move |_| {
                action_actual_stop.fetch_add(1, Ordering::Release);
                injected_owner_failure();
                action_converged.fetch_add(1, Ordering::Release);
            }),
        )
        .expect("reserve exact slot");
    signal.commit_creation();
    signal.publish(terminal(identity, fragment));

    wait_for_unresolved(&supervisor, identity);
    assert!(supervisor.poll_failure().is_none());
    assert_eq!(actual_stop.load(Ordering::Acquire), 1);
    assert_eq!(converged.load(Ordering::Acquire), 0);
    supervisor.shutdown().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_drains_when_called_from_the_runtime() {
    let supervisor = TaskCompletionSupervisor::start(tokio::runtime::Handle::current());
    let identity = identity(94_001, 1);
    let fragment = UniqueId::new(94_003, 94_004);
    let completions = Arc::new(AtomicUsize::new(0));
    let action_completions = Arc::clone(&completions);
    let signal = supervisor
        .reserve(
            identity,
            fragment,
            Box::new(move |_| {
                action_completions.fetch_add(1, Ordering::Release);
            }),
        )
        .expect("reserve exact slot");

    signal.commit_creation();
    signal.publish(terminal(identity, fragment));

    supervisor
        .shutdown()
        .expect("completion owner drains from the runtime");
    assert_eq!(completions.load(Ordering::Acquire), 1);
    let refused = supervisor
        .reserve(
            self::identity(94_011, 1),
            UniqueId::new(94_013, 94_014),
            Box::new(|_| {}),
        )
        .err()
        .unwrap();
    assert_eq!(refused, super::CompletionReservationError::ShuttingDown);
    assert!(
        supervisor.poll_failure().is_none(),
        "normal shutdown is not a runtime failure"
    );
}

#[derive(Default)]
struct CompletionExitGate {
    state: std::sync::Mutex<(bool, bool)>,
    changed: std::sync::Condvar,
}
impl CompletionExitGate {
    fn enter_and_wait(&self) {
        let mut state = self.state.lock().expect("completion exit gate lock");
        state.0 = true;
        self.changed.notify_all();
        while !state.1 {
            state = self.changed.wait(state).expect("completion exit gate wait");
        }
    }
    fn wait_entered(&self) -> bool {
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut state = self.state.lock().expect("completion exit gate lock");
        while !state.0 {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return false;
            };
            let (next, timeout) = self
                .changed
                .wait_timeout(state, remaining)
                .expect("completion exit gate observation");
            state = next;
            if timeout.timed_out() && !state.0 {
                return false;
            }
        }
        true
    }
    fn release(&self) {
        self.state.lock().expect("completion exit gate lock").1 = true;
        self.changed.notify_all();
    }
}
struct ReleaseCompletionExitGate(Arc<CompletionExitGate>);
impl ReleaseCompletionExitGate {
    fn release(&self) {
        self.0.release();
    }
}
impl Drop for ReleaseCompletionExitGate {
    fn drop(&mut self) {
        // A failed positive observation must not strand the actual owner
        // inside the action or its capture destructor during runtime Drop.
        self.0.release();
    }
}
struct CompletionCaptureExit {
    gate: Option<Arc<CompletionExitGate>>,
    body_entries: Arc<AtomicUsize>,
    exited: Arc<AtomicUsize>,
}
impl CompletionCaptureExit {
    fn observe_body(&self) {
        // Borrow the whole captured owner. Its Drop stays part of the real
        // FnOnce invocation's exit, rather than a separate fake callback.
        self.body_entries.fetch_add(1, Ordering::Release);
    }
}
impl Drop for CompletionCaptureExit {
    fn drop(&mut self) {
        if let Some(gate) = self.gate.as_ref() {
            gate.enter_and_wait();
        }
        self.exited.fetch_add(1, Ordering::Release);
    }
}

#[test]
fn running_action_and_capture_drop_retain_the_exact_slot_until_actual_exit() {
    let runtime = test_runtime();
    let mut observations = Vec::new();
    // The same identity remains held while the action or its capture exits.
    for capture_drop in [false, true] {
        let supervisor = TaskCompletionSupervisor::start(runtime.handle().clone());
        let gate = Arc::new(CompletionExitGate::default());
        let release = ReleaseCompletionExitGate(Arc::clone(&gate));
        let body_entries = Arc::new(AtomicUsize::new(0));
        let capture_exits = Arc::new(AtomicUsize::new(0));
        let captured = CompletionCaptureExit {
            gate: capture_drop.then(|| Arc::clone(&gate)),
            body_entries: Arc::clone(&body_entries),
            exited: Arc::clone(&capture_exits),
        };
        let action_gate = Arc::clone(&gate);
        let task = identity(95_001 + i64::from(capture_drop) * 100, 1);
        let fragment = UniqueId::new(95_003, 95_004);
        let signal = supervisor
            .reserve(
                task,
                fragment,
                Box::new(move |_| {
                    captured.observe_body();
                    if !capture_drop {
                        action_gate.enter_and_wait();
                    }
                }),
            )
            .expect("reserve actual action slot");
        signal.commit_creation();
        signal.publish(terminal(task, fragment));
        let entered = gate.wait_entered();

        let duplicate = supervisor.reserve(task, fragment, Box::new(|_| {})).err();
        let probe_task = identity(95_011 + i64::from(capture_drop) * 100, 1);
        let probe_fragment = UniqueId::new(95_013, 95_014);
        let probe = supervisor
            .reserve(probe_task, probe_fragment, Box::new(|_| {}))
            .expect("a distinct original completion may be admitted");
        probe.commit_creation();
        probe.publish(terminal(probe_task, probe_fragment));
        release.release();
        // shutdown joins the existing owner. No negative assertion runs
        // with either real action/destructor still behind its gate.
        let joined = supervisor.shutdown();
        observations.push((
            capture_drop,
            entered,
            task,
            duplicate,
            body_entries.load(Ordering::Acquire),
            capture_exits.load(Ordering::Acquire),
            joined,
        ));
    }
    for (capture_drop, entered, task, duplicate, entries, exits, joined) in observations {
        assert!(
            joined.is_ok(),
            "the actual completion owner must join: {joined:?}"
        );
        assert!(
            entered,
            "the real exit gate must be reached (capture_drop={capture_drop})"
        );
        assert_eq!(entries, 1);
        assert_eq!(exits, 1, "the original closure capture must really exit");
        assert!(matches!(
            duplicate,
            Some(super::CompletionReservationError::Duplicate(actual)) if actual == task
        ));
    }
}

#[test]
fn one_panicked_completion_keeps_its_unresolved_slot_and_drains_an_accepted_sibling() {
    let runtime = test_runtime();
    let supervisor = TaskCompletionSupervisor::start(runtime.handle().clone());
    let gate = Arc::new(CompletionExitGate::default());
    let release = ReleaseCompletionExitGate(Arc::clone(&gate));
    let action_gate = Arc::clone(&gate);
    let failed = identity(96_001, 1);
    let failed_fragment = UniqueId::new(96_003, 96_004);
    let failed_signal = supervisor
        .reserve(
            failed,
            failed_fragment,
            Box::new(move |_| {
                action_gate.enter_and_wait();
                injected_owner_failure();
            }),
        )
        .expect("reserve the actual failing action");
    failed_signal.commit_creation();
    failed_signal.publish(terminal(failed, failed_fragment));
    let entered = gate.wait_entered();

    let sibling = identity(96_011, 1);
    let sibling_fragment = UniqueId::new(96_013, 96_014);
    let sibling_exits = Arc::new(AtomicUsize::new(0));
    let completed_sibling = Arc::clone(&sibling_exits);
    let sibling_signal = supervisor
        .reserve(
            sibling,
            sibling_fragment,
            Box::new(move |_| {
                completed_sibling.fetch_add(1, Ordering::Release);
            }),
        )
        .expect("the sibling is accepted before the first action can panic");
    sibling_signal.commit_creation();
    sibling_signal.publish(terminal(sibling, sibling_fragment));

    release.release();
    wait_for_unresolved(&supervisor, failed);
    let next = identity(96_021, 1);
    let next_fragment = UniqueId::new(96_023, 96_024);
    let next_exits = Arc::new(AtomicUsize::new(0));
    let observed = next_exits.clone();
    let next_signal = supervisor
        .reserve(
            next,
            next_fragment,
            Box::new(move |_| {
                observed.fetch_add(1, Ordering::Release);
            }),
        )
        .expect("admit new work after the exact failure");
    next_signal.commit_creation();
    next_signal.publish(terminal(next, next_fragment));
    let joined = supervisor.shutdown();
    let failure = supervisor.poll_failure();
    let (failed_slot_retained, sibling_slot_retained) = {
        let state = supervisor
            .shared
            .state
            .lock()
            .expect("actual completion slots");
        (
            state.slots.contains_key(&failed),
            state.slots.contains_key(&sibling),
        )
    };
    let sibling_exits = sibling_exits.load(Ordering::Acquire);
    assert!(
        entered,
        "the actual action must have started before sibling admission"
    );
    joined.unwrap();
    assert!(failure.is_none());
    assert_eq!(next_exits.load(Ordering::Acquire), 1);
    assert!(
        !supervisor
            .shared
            .state
            .lock()
            .unwrap()
            .slots
            .contains_key(&next)
    );
    assert!(
        failed_slot_retained && !sibling_slot_retained && sibling_exits == 1,
        "an unresolved action retains responsibility while the accepted sibling really exits: failed_slot_retained={failed_slot_retained}, sibling_slot_retained={sibling_slot_retained}, sibling_exits={sibling_exits}"
    );
}

#[test]
fn uncommitted_creation_disposes_its_capture_without_invoking_the_action() {
    let runtime = test_runtime();
    let supervisor = TaskCompletionSupervisor::start(runtime.handle().clone());
    let gate = Arc::new(CompletionExitGate::default());
    let release = ReleaseCompletionExitGate(Arc::clone(&gate));
    let entries = Arc::new(AtomicUsize::new(0));
    let exits = Arc::new(AtomicUsize::new(0));
    let captured = CompletionCaptureExit {
        gate: Some(Arc::clone(&gate)),
        body_entries: Arc::clone(&entries),
        exited: Arc::clone(&exits),
    };
    let task = identity(97_001, 1);
    let reserved = supervisor
        .reserve(
            task,
            UniqueId::new(97_003, 97_004),
            Box::new(move |_| captured.observe_body()),
        )
        .expect("reserve a real uncommitted creation");
    drop(reserved);
    let disposing = gate.wait_entered();
    let duplicate = supervisor
        .reserve(task, UniqueId::new(97_003, 97_004), Box::new(|_| {}))
        .err();
    release.release();
    let joined = supervisor.shutdown();
    assert!(
        disposing,
        "withdrawal must reach the actual capture destructor"
    );
    assert!(joined.is_ok(), "actual withdrawal must drain: {joined:?}");
    assert_eq!(
        entries.load(Ordering::Acquire),
        0,
        "withdrawal never invokes completion"
    );
    assert_eq!(exits.load(Ordering::Acquire), 1);
    assert!(matches!(
        duplicate,
        Some(super::CompletionReservationError::Duplicate(actual)) if actual == task
    ));
}

#[test]
fn blocking_completion_does_not_stall_an_accepted_sibling_on_one_async_worker() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_time()
        .build()
        .unwrap();
    let supervisor = TaskCompletionSupervisor::start(runtime.handle().clone());
    let gate = Arc::new(CompletionExitGate::default());
    let release = ReleaseCompletionExitGate(Arc::clone(&gate));
    let action_gate = Arc::clone(&gate);
    let task = identity(98_001, 1);
    let fragment = UniqueId::new(98_003, 98_004);
    let first = supervisor
        .reserve(
            task,
            fragment,
            Box::new(move |_| action_gate.enter_and_wait()),
        )
        .unwrap();
    first.commit_creation();
    first.publish(terminal(task, fragment));
    let entered = gate.wait_entered();
    let sibling = identity(98_011, 1);
    let sibling_fragment = UniqueId::new(98_013, 98_014);
    let exits = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&exits);
    let second = supervisor
        .reserve(
            sibling,
            sibling_fragment,
            Box::new(move |_| {
                observed.fetch_add(1, Ordering::Release);
            }),
        )
        .unwrap();
    second.commit_creation();
    second.publish(terminal(sibling, sibling_fragment));
    let deadline = Instant::now() + Duration::from_secs(5);
    while exits.load(Ordering::Acquire) == 0 && Instant::now() < deadline {
        std::thread::yield_now();
    }
    let sibling_exited_while_blocked = exits.load(Ordering::Acquire);
    release.release();
    let joined = supervisor.shutdown();
    assert!(entered);
    assert!(joined.is_ok(), "both real actions must join: {joined:?}");
    assert_eq!(
        sibling_exited_while_blocked, 1,
        "a blocked cleanup cannot hold the sole async worker"
    );
}

#[test]
fn old_publisher_cannot_fill_a_reused_exact_task_reservation() {
    let runtime = test_runtime();
    let supervisor = TaskCompletionSupervisor::start(runtime.handle().clone());
    let task = identity(99_001, 1);
    let fragment = UniqueId::new(99_003, 99_004);
    let old = supervisor
        .reserve(
            task,
            fragment,
            Box::new(|_| panic!("withdrawn action must never run")),
        )
        .unwrap();
    let old_signal = old.signal();
    drop(old);
    // Wait for actual disposal and join, rather than merely dropping the
    // reservation and presuming its capacity has already returned.
    let deadline = Instant::now() + Duration::from_secs(5);
    let next = loop {
        match supervisor.reserve(task, fragment, Box::new(|_| {})) {
            Ok(next) => break next,
            Err(super::CompletionReservationError::Duplicate(_)) if Instant::now() < deadline => {
                std::thread::yield_now()
            }
            Err(error) => panic!("actual withdrawal did not release its position: {error}"),
        }
    };
    next.commit_creation();
    old_signal.publish(terminal(task, fragment));
    let old_filled_new_slot = supervisor
        .shared
        .state
        .lock()
        .unwrap()
        .slots
        .get(&task)
        .unwrap()
        .fact_received;
    next.publish(terminal(task, fragment));
    let joined = supervisor.shutdown();
    assert!(
        joined.is_ok(),
        "the current exact reservation drains: {joined:?}"
    );
    assert!(
        !old_filled_new_slot,
        "a withdrawn publisher cannot target a later reservation of the same identity"
    );
}

#[test]
fn dropping_the_application_handle_does_not_abort_accepted_completion() {
    let runtime = test_runtime();
    let supervisor = TaskCompletionSupervisor::start(runtime.handle().clone());
    let gate = Arc::new(CompletionExitGate::default());
    let release = ReleaseCompletionExitGate(Arc::clone(&gate));
    let action_gate = Arc::clone(&gate);
    let task = identity(100_001, 1);
    let fragment = UniqueId::new(100_003, 100_004);
    let first = supervisor
        .reserve(
            task,
            fragment,
            Box::new(move |_| action_gate.enter_and_wait()),
        )
        .unwrap();
    let signal = first.commit_creation();
    drop(first);
    signal.publish(terminal(task, fragment));
    let entered = gate.wait_entered();
    let sibling = identity(100_011, 1);
    let sibling_fragment = UniqueId::new(100_013, 100_014);
    let exits = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&exits);
    let second = supervisor
        .reserve(
            sibling,
            sibling_fragment,
            Box::new(move |_| {
                observed.fetch_add(1, Ordering::Release);
            }),
        )
        .unwrap();
    let sibling_signal = second.commit_creation();
    drop(second);
    sibling_signal.publish(terminal(sibling, sibling_fragment));
    let shared = Arc::downgrade(&supervisor.shared);
    drop(supervisor);
    release.release();
    let deadline = Instant::now() + Duration::from_secs(5);
    while shared.upgrade().is_some() && Instant::now() < deadline {
        std::thread::yield_now();
    }
    assert!(entered);
    assert!(
        shared.upgrade().is_none(),
        "the existing owner must finish real work and release custody"
    );
    assert_eq!(exits.load(Ordering::Acquire), 1);
}

#[test]
fn a_runtime_that_never_polled_its_owner_cannot_admit_a_task() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let supervisor = TaskCompletionSupervisor::start(runtime.handle().clone());
    drop(runtime);
    assert!(
        supervisor.poll_failure().is_some(),
        "supervision sees a lost queue before the next admission"
    );
    let refusal = supervisor
        .reserve(
            identity(103_001, 1),
            UniqueId::new(103_003, 103_004),
            Box::new(|_| panic!("unavailable runtime cannot run work")),
        )
        .err()
        .unwrap();
    assert!(matches!(
        refusal,
        super::CompletionReservationError::Unavailable(_)
    ));
    assert!(supervisor.poll_failure().is_some());
    assert!(supervisor.shared.state.lock().unwrap().slots.is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn current_thread_callers_await_the_same_actual_drain() {
    let supervisor = TaskCompletionSupervisor::start(tokio::runtime::Handle::current());
    let task = identity(104_001, 1);
    let fragment = UniqueId::new(104_003, 104_004);
    let exits = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&exits);
    let reserved = supervisor
        .reserve(
            task,
            fragment,
            Box::new(move |_| {
                observed.fetch_add(1, Ordering::Release);
            }),
        )
        .unwrap();
    reserved.commit_creation();
    reserved.publish(terminal(task, fragment));
    assert!(
        supervisor
            .shutdown()
            .unwrap_err()
            .contains("must be awaited")
    );
    supervisor
        .shutdown_async()
        .await
        .expect("the original owner and action actually join");
    assert_eq!(exits.load(Ordering::Acquire), 1);
}

struct CompletionOpaquePayload {
    gate: Arc<CompletionExitGate>,
    exits: Arc<AtomicUsize>,
    secondary_exits: Arc<AtomicUsize>,
}
struct CompletionSecondaryPayload(Arc<AtomicUsize>);
impl Drop for CompletionSecondaryPayload {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Release);
    }
}
impl Drop for CompletionOpaquePayload {
    fn drop(&mut self) {
        self.gate.enter_and_wait();
        self.exits.fetch_add(1, Ordering::Release);
        std::panic::panic_any(CompletionSecondaryPayload(Arc::clone(
            &self.secondary_exits,
        )));
    }
}

#[test]
fn opaque_panic_disposal_keeps_completion_custody_and_secondary_payload() {
    let runtime = test_runtime();
    let supervisor = TaskCompletionSupervisor::start(runtime.handle().clone());
    let task = identity(105_001, 1);
    let fragment = UniqueId::new(105_003, 105_004);
    // This is the physical supervisor's bounded opaque-disposal contract.
    // Task convergence is exercised by the real Node capture test, never
    // inferred from a standalone callback or a synthetic status owner.
    let gate = Arc::new(CompletionExitGate::default());
    let release = ReleaseCompletionExitGate(Arc::clone(&gate));
    let exits = Arc::new(AtomicUsize::new(0));
    let secondary_exits = Arc::new(AtomicUsize::new(0));
    let mut payload = Some(CompletionOpaquePayload {
        gate: Arc::clone(&gate),
        exits: Arc::clone(&exits),
        secondary_exits: Arc::clone(&secondary_exits),
    });
    let action = supervisor
        .reserve(
            task,
            fragment,
            Box::new(move |_| {
                std::panic::panic_any(payload.take().expect("one original opaque payload"));
            }),
        )
        .unwrap();
    action.commit_creation();
    action.publish(terminal(task, fragment));
    let disposing = gate.wait_entered();
    // A is inside the original payload destructor, not an async readiness
    // callback. An independently accepted sibling must still really exit.
    let sibling = identity(105_011, 1);
    let sibling_fragment = UniqueId::new(105_013, 105_014);
    let sibling_exits = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&sibling_exits);
    let sibling_work = supervisor
        .reserve(
            sibling,
            sibling_fragment,
            Box::new(move |_| {
                observed.fetch_add(1, Ordering::Release);
            }),
        )
        .unwrap();
    sibling_work.commit_creation();
    sibling_work.publish(terminal(sibling, sibling_fragment));
    let deadline = Instant::now() + Duration::from_secs(5);
    while sibling_exits.load(Ordering::Acquire) == 0 && Instant::now() < deadline {
        std::thread::yield_now();
    }
    let sibling_exited_before_release = sibling_exits.load(Ordering::Acquire);
    release.release();
    let joined = supervisor.shutdown();
    assert!(disposing);
    assert_eq!(sibling_exited_before_release, 1);
    joined.unwrap();
    assert_eq!(
        exits.load(Ordering::Acquire),
        1,
        "never retry a partially destroyed payload"
    );
    assert_eq!(
        secondary_exits.load(Ordering::Acquire),
        0,
        "the secondary opaque holder stays in its original bounded custody"
    );
    let state = supervisor.shared.state.lock().unwrap();
    assert_eq!(
        state.slots.len(),
        1,
        "the exited sibling returned its independent slot"
    );
    assert_eq!(state.slots[&task].phase, super::CompletionPhase::Unresolved);
    assert!(
        state.custody.is_some(),
        "the original unresolved slot keeps its finite custody"
    );
    drop(state);
    assert!(supervisor.poll_failure().is_none());
}

/// An invalid fragment fact must park only its own private slot. The shared
/// ready queue remains intact, including for work admitted after the refusal.
#[test]
fn mismatched_terminal_retains_only_the_original_completion_slot() {
    let runtime = test_runtime();
    let supervisor = TaskCompletionSupervisor::start(runtime.handle().clone());
    let broken = identity(106_001, 1);
    let fragment = UniqueId::new(106_003, 106_004);
    let original = supervisor
        .reserve(broken, fragment, Box::new(|_| panic!("wrong fragment")))
        .unwrap();
    original.commit_creation();
    original.publish(terminal(broken, UniqueId::new(106_005, 106_006)));
    original.publish(terminal(broken, fragment));
    wait_for_unresolved(&supervisor, broken);
    let later = identity(106_011, 2);
    let completed = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&completed);
    let next = supervisor
        .reserve(
            later,
            fragment,
            Box::new(move |_| {
                observed.fetch_add(1, Ordering::Release);
            }),
        )
        .unwrap();
    next.commit_creation();
    next.publish(terminal(later, fragment));
    supervisor.shutdown().unwrap();
    assert!(supervisor.poll_failure().is_none());
    assert_eq!(completed.load(Ordering::Acquire), 1);
    let state = supervisor.shared.state.lock().unwrap();
    assert_eq!(state.slots.len(), 1);
    assert!(state.slots.contains_key(&broken));
}

/// A lost receiver can predate the first poll. Forced shutdown must use the
/// process stop boundary even when no original completion has been accepted.
#[cfg(unix)]
#[test]
fn closed_completion_channel_stops_the_process_before_drain() {
    use novarocks_observation_markers::PROCESS_STOP;
    use std::os::unix::process::ExitStatusExt;
    const CHILD: &str = "NOVAROCKS_COMPLETION_CHANNEL_CHILD";
    if std::env::var_os(CHILD).is_some() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let supervisor = TaskCompletionSupervisor::start(runtime.handle().clone());
        drop(runtime);
        let replacement = test_runtime();
        replacement.block_on(supervisor.shutdown_async()).unwrap();
        panic!("closed shared channel unexpectedly drained");
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            std::thread::current().name().unwrap(),
            "--nocapture",
        ])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let log = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.signal(), Some(6), "{log}");
    assert!(
        log.contains(&format!(
            "{PROCESS_STOP} category=shared_corruption component=task_completion"
        )),
        "{log}"
    );
}
