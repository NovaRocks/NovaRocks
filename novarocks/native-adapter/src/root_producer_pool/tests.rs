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

//! These tests inspect slot generations, owned job captures and actual cleanup receipts.

use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::task::Wake;
use std::time::{Duration, Instant};
const WAIT: Duration = Duration::from_secs(5);
const BUDGET: usize = 8 * MIN_STACK;
const EXIT: RootCleanupPlan = RootCleanupPlan::new(&[0]);
struct FakeJob {
    turn: Box<dyn Fn() -> RootProducerTurn + Send + Sync>,
    cancel: Box<dyn Fn() + Send + Sync>,
    exit: Box<dyn Fn() + Send + Sync>,
}
impl RootProducerJob for FakeJob {
    fn turn(&self) -> RootProducerTurn {
        (self.turn)()
    }
    fn cancel(&self) {
        (self.cancel)()
    }
    fn cleanup_step(
        &self,
        phase: u16,
        _predecessors: RootCleanupPredecessors,
        _completion: RootCleanupCompletion,
    ) -> RootCleanupProgress {
        assert_eq!(phase, 0);
        (self.exit)();
        RootCleanupProgress::Exited
    }
}
#[derive(Default)]
struct Gate {
    state: Mutex<(bool, bool)>,
    changed: Condvar,
}
impl Gate {
    fn enter(&self) {
        let mut s = self.state.lock().unwrap();
        s.0 = true;
        self.changed.notify_all();
        while !s.1 {
            s = self.changed.wait(s).unwrap();
        }
    }
    fn wait_entered(&self) {
        let s = self.state.lock().unwrap();
        let (s, _) = self.changed.wait_timeout_while(s, WAIT, |s| !s.0).unwrap();
        assert!(s.0, "actual worker must enter controlled work");
    }
    fn release(&self) {
        self.state.lock().unwrap().1 = true;
        self.changed.notify_all();
    }
}
struct ReleaseGate(Arc<Gate>);
impl Drop for ReleaseGate {
    fn drop(&mut self) {
        self.0.release();
    }
}
fn pool(positions: usize) -> (Arc<RootProducerPool>, Arc<ResultRetainedBudget>) {
    let budget = ResultRetainedBudget::new(NonZeroUsize::new(BUDGET).unwrap());
    let pool = RootProducerPool::try_new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(positions).unwrap(),
        MIN_STACK,
        budget.clone(),
        Arc::new(ExecutionHealth::new()),
    )
    .unwrap();
    (pool, budget)
}
fn reserve(
    pool: &RootProducerPool,
    budget: &Arc<ResultRetainedBudget>,
    plan: RootCleanupPlan,
) -> Result<RootProducerReservation, RootProducerReserveFailure> {
    let bytes = root_exit_metadata_bytes(plan).unwrap();
    let ResultWriteAdmission::Granted(credit) = budget.try_reserve_process(bytes).unwrap() else {
        panic!("test metadata must be actually reserved");
    };
    pool.reserve_inner(plan, RootExitMetadata::Test { _credit: credit })
}
fn install(
    pool: &RootProducerPool,
    budget: &Arc<ResultRetainedBudget>,
    plan: RootCleanupPlan,
    job: Arc<dyn RootProducerJob>,
) -> RootProducerRegistration {
    match reserve(pool, budget, plan).unwrap().commit(job) {
        Ok(r) => r,
        Err(e) => panic!("unexpected commit refusal: {}", e.cause),
    }
}

fn register(pool: &RootProducerPool, job: &Arc<dyn RootProducerJob>) -> RootProducerRegistration {
    install(pool, &pool.fixture_budget, EXIT, job.clone())
}
fn assert_retained_bytes(budget: &Arc<ResultRetainedBudget>, retained: usize) {
    assert!(matches!(
        budget.try_reserve_process(BUDGET - retained).unwrap(),
        ResultWriteAdmission::Granted(_)
    ));
    if retained > 0 {
        assert!(matches!(
            budget.try_reserve_process(BUDGET - retained + 1).unwrap(),
            ResultWriteAdmission::Blocked
        ));
    }
}
fn wait_drained(pool: &RootProducerPool) {
    let state = pool.core.state.lock().unwrap();
    let (state, _) = pool
        .core
        .changed
        .wait_timeout_while(state, WAIT, |s| {
            s.slots
                .iter()
                .any(|s| !matches!(s.phase, Phase::Free | Phase::Unresolved | Phase::Reserved))
        })
        .unwrap();
    assert!(
        state
            .slots
            .iter()
            .all(|s| matches!(s.phase, Phase::Free | Phase::Unresolved | Phase::Reserved)),
        "all schedulable CPU calls drain; Unresolved is not physical exit"
    );
}

fn complete_new_job(pool: &RootProducerPool, budget: &Arc<ResultRetainedBudget>) {
    let next = install(
        pool,
        budget,
        EXIT,
        Arc::new(FakeJob {
            turn: Box::new(|| RootProducerTurn::Complete),
            cancel: Box::new(|| panic!("unexpected cancellation")),
            exit: Box::new(|| {}),
        }),
    );
    let exit = next.exit_observation();
    next.wake().unwrap();
    wait_drained(pool);
    assert_eq!(exit.status(), RootProducerExitStatus::Exited);
}

#[test]
fn first_termination_on_a_producer_does_not_charge_the_role_timer_to_that_producer() {
    use novarocks_memory::attribution::binding::flush_current;
    let memory = crate::worker_test_support::test_local_memory();
    let producer = memory.create_service_observation();
    let service = memory.create_service_observation();
    let activity = test_activity();
    activity.bind_schedule_observation(&service);
    let task = prefix_channel().spec().task;
    let work = activity.root_producer(task, 0, 1);
    let before = service.snapshot().tagged_bytes;
    producer.run(|| work.begin_cleanup());
    flush_current();
    assert!(service.snapshot().tagged_bytes > before);
    assert_eq!(producer.snapshot().tagged_bytes, 0);
    assert!(activity.has_active_local_work());
    work.exited();
    assert!(!activity.has_active_local_work());
    assert_eq!(producer.snapshot().tagged_bytes, 0);
}

#[test]
fn root_pool_cancel_and_dispose_keep_the_original_job_observation() {
    use novarocks_memory::attribution::{ATTRIBUTION_TOKEN_BYTES, binding::flush_current};
    use std::hint::black_box;

    struct ObservedJob {
        observation: LaneShards,
        entered: Arc<Gate>,
        phases: Arc<Mutex<Vec<&'static str>>>,
    }
    impl ObservedJob {
        fn record(&self, phase: &'static str) {
            let before = self.observation.snapshot().tagged_bytes;
            let held = black_box(vec![0u8; 1024]);
            flush_current();
            assert_eq!(
                self.observation.snapshot().tagged_bytes - before,
                (1024 + ATTRIBUTION_TOKEN_BYTES) as i128,
                "{phase} allocation belongs to the original job",
            );
            drop(black_box(held));
            self.phases.lock().unwrap().push(phase);
        }
    }
    impl RootProducerJob for ObservedJob {
        fn memory_observation(&self) -> &LaneShards {
            &self.observation
        }
        fn turn(&self) -> RootProducerTurn {
            self.record("turn");
            self.entered.enter();
            RootProducerTurn::Idle
        }
        fn cancel(&self) {
            self.record("cancel");
        }
        fn cleanup_step(
            &self,
            _phase: u16,
            _predecessors: RootCleanupPredecessors,
            completion: RootCleanupCompletion,
        ) -> RootCleanupProgress {
            self.record("cleanup");
            let observation = self.observation.clone();
            let phases = self.phases.clone();
            completion.defer(self.observation.clone(), move || {
                let before = observation.snapshot().tagged_bytes;
                let held = black_box(vec![0u8; 1024]);
                flush_current();
                assert_eq!(
                    observation.snapshot().tagged_bytes - before,
                    (1024 + ATTRIBUTION_TOKEN_BYTES) as i128,
                    "the deferred callback must retain the original job observation",
                );
                drop(black_box(held));
                phases.lock().unwrap().push("cleanup return");
                RootCleanupProgress::Exited
            })
        }
    }
    impl Drop for ObservedJob {
        fn drop(&mut self) {
            self.record("dispose");
        }
    }

    let owner = crate::worker_test_support::test_local_memory().create_service_observation();
    let (pool, budget) = pool(1);
    let phases = Arc::new(Mutex::new(Vec::with_capacity(5)));
    let gate = Arc::new(Gate::default());
    let release = ReleaseGate(gate.clone());
    let job = Arc::new(ObservedJob {
        observation: owner.clone(),
        entered: gate.clone(),
        phases: phases.clone(),
    });
    let registration = install(&pool, &budget, EXIT, job);
    let exit = registration.exit_observation();
    registration.wake().unwrap();
    gate.wait_entered();
    drop(release);
    pool.shutdown().unwrap();
    assert_eq!(exit.status(), RootProducerExitStatus::Exited);
    assert_eq!(
        &*phases.lock().unwrap(),
        &["turn", "cancel", "cleanup", "cleanup return", "dispose"]
    );
    assert_eq!(owner.snapshot().tagged_bytes, 0);
}
// These regressions exercise real once cleanup callbacks and the RPC
// session's exact phase-8 predicate. Field emptiness is deliberately a
// different oracle from the original callback's actual return.
struct CleanupCapture {
    phase: u16,
    panic_phase: Option<u16>,
    gate: Option<Arc<Gate>>,
    drops: Arc<[AtomicUsize; 2]>,
}
impl Drop for CleanupCapture {
    fn drop(&mut self) {
        if let Some(gate) = &self.gate {
            gate.enter();
        }
        self.drops[usize::from(self.phase - 6)].fetch_add(1, Ordering::SeqCst);
        assert_ne!(
            self.panic_phase,
            Some(self.phase),
            "original cleanup capture destructor panic"
        );
    }
}
struct PrefixJob {
    client: Mutex<Option<CleanupCapture>>,
    builder: Mutex<Option<CleanupCapture>>,
    producer: Mutex<Option<novarocks_worker::root_result_channel::RootProducerExit>>,
    receipts: Arc<[AtomicUsize; 4]>,
    independent: Arc<AtomicUsize>,
    turn_panics: bool,
    unknown_phase: Option<u16>,
}
impl RootProducerJob for PrefixJob {
    fn turn(&self) -> RootProducerTurn {
        assert!(
            !self.turn_panics,
            "original turn panic before successful cleanup"
        );
        RootProducerTurn::Complete
    }
    fn cancel(&self) {}
    fn cleanup_step(
        &self,
        phase: u16,
        predecessors: RootCleanupPredecessors,
        completion: RootCleanupCompletion,
    ) -> RootCleanupProgress {
        self.receipts[usize::from(phase - 6)].store(
            if predecessors.all_exited() { 1 } else { 2 },
            Ordering::SeqCst,
        );
        match phase {
            6 => {
                let capture = self.client.lock().unwrap().take();
                drop(capture);
            }
            7 => {
                let capture = self.builder.lock().unwrap().take();
                let unknown = self.unknown_phase == Some(phase);
                return completion.defer(self.memory_observation().clone(), move || {
                    drop(capture);
                    if unknown {
                        RootCleanupProgress::Unresolved
                    } else {
                        RootCleanupProgress::Exited
                    }
                });
            }
            8 => {
                if !crate::root_result_session::encoder_cleanup_ready(
                    predecessors,
                    false,
                    self.builder.lock().unwrap().is_some(),
                ) {
                    return RootCleanupProgress::Unresolved;
                }
                let producer = self.producer.lock().unwrap().take();
                if let Some(producer) = producer {
                    assert!(producer.finish_encoder().is_none());
                }
            }
            9 => {
                self.independent.fetch_add(1, Ordering::SeqCst);
            }
            _ => unreachable!("closed test cleanup plan"),
        }
        if self.unknown_phase == Some(phase) {
            RootCleanupProgress::Unresolved
        } else {
            RootCleanupProgress::Exited
        }
    }
}
fn prefix_channel() -> Arc<novarocks_worker::root_result_channel::RootResultChannel> {
    use novarocks_execution::runtime::task::io::RootResultWriteSpec;
    use novarocks_execution_types::TaskIdentity;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_result_types::{FrozenRootOutput, RootOutputContract, RootProfileId};
    let limits = novarocks_worker::WorkerResultRetainedLimits::try_new(
        256 * 1024 * 1024,
        4 * 1024 * 1024 * 1024,
    )
    .unwrap();
    let budget = ResultRetainedBudget::new(limits.per_process());
    novarocks_worker::root_result_channel::RootResultChannel::try_open(
        RootResultWriteSpec {
            task: TaskIdentity::new(
                QueryExecutionId::new(QueryId::new(117001, 117002), AttemptId::new(1).unwrap())
                    .unwrap(),
                StageId::new(1).unwrap(),
                TaskId::new(1).unwrap(),
                novarocks_cluster_types::testkit::worker_process_id(),
            ),
            contract: Arc::new(RootOutputContract::new(
                RootProfileId::V1,
                FrozenRootOutput::CountOnly,
            )),
        },
        budget,
        limits,
        Arc::new(ExecutionHealth::default()),
    )
    .unwrap()
}
fn prefix_job(
    channel: &Arc<novarocks_worker::root_result_channel::RootResultChannel>,
    panic_phase: Option<u16>,
    turn_panics: bool,
    unknown_phase: Option<u16>,
    gate: Option<Arc<Gate>>,
) -> (Arc<PrefixJob>, Arc<[AtomicUsize; 2]>) {
    let producer = channel.start_producer().unwrap();
    channel.request_finish().unwrap();
    channel.publish_end().unwrap();
    let drops = Arc::new(std::array::from_fn(|_| AtomicUsize::new(0)));
    (
        Arc::new(PrefixJob {
            client: Mutex::new(Some(CleanupCapture {
                phase: 6,
                panic_phase,
                gate: None,
                drops: drops.clone(),
            })),
            builder: Mutex::new(Some(CleanupCapture {
                phase: 7,
                panic_phase,
                gate,
                drops: drops.clone(),
            })),
            producer: Mutex::new(Some(producer)),
            receipts: Arc::new(std::array::from_fn(|_| AtomicUsize::new(0))),
            independent: Arc::new(AtomicUsize::new(0)),
            turn_panics,
            unknown_phase,
        }),
        drops,
    )
}
#[test]
fn a_taken_capture_with_panicked_or_unknown_exit_cannot_release_the_real_encoder() {
    const PLAN: RootCleanupPlan = RootCleanupPlan::new(&[6, 7, 8, 9]);
    for phase in [6, 7] {
        for panic in [false, true] {
            let (pool, budget) = pool(1);
            let channel = prefix_channel();
            let (job, drops) = prefix_job(
                &channel,
                panic.then_some(phase),
                false,
                (!panic).then_some(phase),
                None,
            );
            let registration = install(&pool, &budget, PLAN, job.clone());
            let exit = registration.exit_observation();
            registration.wake().unwrap();
            wait_drained(&pool);
            pool.shutdown().unwrap();
            assert!(job.client.lock().unwrap().is_none() && job.builder.lock().unwrap().is_none());
            assert_eq!(drops[0].load(Ordering::SeqCst), 1);
            assert_eq!(drops[1].load(Ordering::SeqCst), 1);
            assert_eq!(
                job.receipts[2].load(Ordering::SeqCst),
                2,
                "the pool reports the actual incomplete prefix even though both fields are empty"
            );
            assert!(
                job.producer.lock().unwrap().is_some(),
                "unknown capture exit retains the original encoder responsibility"
            );
            assert_eq!(
                channel
                    .try_ownership_snapshot()
                    .unwrap()
                    .unwrap()
                    .producers_exited,
                0,
                "the original encoder has not supplied its physical exit"
            );
            assert_eq!(
                job.independent.load(Ordering::SeqCst),
                1,
                "later independent reporting-authority cleanup still runs once"
            );
            assert_eq!(exit.status(), RootProducerExitStatus::Unresolved);
        }
    }
}
#[test]
fn an_in_flight_capture_does_not_advance_the_original_cleanup_prefix() {
    const PLAN: RootCleanupPlan = RootCleanupPlan::new(&[6, 7, 8, 9]);
    let (pool, budget) = pool(1);
    let channel = prefix_channel();
    let gate = Arc::new(Gate::default());
    let release = ReleaseGate(gate.clone());
    let (job, drops) = prefix_job(&channel, None, false, None, Some(gate.clone()));
    let registration = install(&pool, &budget, PLAN, job.clone());
    let exit = registration.exit_observation();
    registration.wake().unwrap();
    gate.wait_entered();
    let (parked, scheduled, exited) = {
        let state = pool.core.state.lock().unwrap();
        let (state, _) = pool
            .core
            .changed
            .wait_timeout_while(state, WAIT, |state| {
                state.slots[registration.ticket.index].running
            })
            .unwrap();
        let slot = &state.slots[registration.ticket.index];
        (
            !slot.running
                && !slot.queued
                && slot.cleanup_result == Some(RootCleanupProgress::Pending),
            slot.next_cleanup,
            slot.cleanup_exited_through,
        )
    };
    let field_empty = job.builder.lock().unwrap().is_none();
    let encoder_held = job.producer.lock().unwrap().is_some();
    let observed = exit.status();
    drop(release);
    wait_drained(&pool);
    pool.shutdown().unwrap();
    assert!(parked && field_empty && encoder_held);
    assert_eq!(
        (scheduled, exited),
        (1, 1),
        "Started is not Exited while the actual destructor is still running"
    );
    assert_eq!(observed, RootProducerExitStatus::Pending);
    assert_eq!(drops[1].load(Ordering::SeqCst), 1);
    assert_eq!(exit.status(), RootProducerExitStatus::Exited);
}
#[test]
fn a_turn_failure_does_not_replace_the_actual_cleanup_prefix_receipt() {
    const PLAN: RootCleanupPlan = RootCleanupPlan::new(&[6, 7, 8, 9]);
    let (pool, budget) = pool(1);
    let channel = prefix_channel();
    let (job, drops) = prefix_job(&channel, None, true, None, None);
    let registration = install(&pool, &budget, PLAN, job.clone());
    let exit = registration.exit_observation();
    registration.wake().unwrap();
    wait_drained(&pool);
    pool.shutdown().unwrap();
    assert_eq!(drops[0].load(Ordering::SeqCst), 1);
    assert_eq!(drops[1].load(Ordering::SeqCst), 1);
    for receipt in job.receipts.iter() {
        assert_eq!(receipt.load(Ordering::SeqCst), 1);
    }
    assert!(job.producer.lock().unwrap().is_none());
    assert_eq!(
        channel
            .try_ownership_snapshot()
            .unwrap()
            .unwrap()
            .producers_exited,
        1,
        "the encoder's real captures exited despite a separate unknown turn"
    );
    assert_eq!(job.independent.load(Ordering::SeqCst), 1);
    assert_eq!(
        exit.status(),
        RootProducerExitStatus::Unresolved,
        "successful cleanup never erases the unknown original job obligation"
    );
}
#[test]
fn never_acquired_captures_still_complete_the_original_cleanup_prefix() {
    const PLAN: RootCleanupPlan = RootCleanupPlan::new(&[6, 7, 8, 9]);
    let (pool, budget) = pool(1);
    let job = Arc::new(PrefixJob {
        client: Mutex::new(None),
        builder: Mutex::new(None),
        producer: Mutex::new(None),
        receipts: Arc::new(std::array::from_fn(|_| AtomicUsize::new(0))),
        independent: Arc::new(AtomicUsize::new(0)),
        turn_panics: false,
        unknown_phase: None,
    });
    let registration = install(&pool, &budget, PLAN, job.clone());
    let exit = registration.exit_observation();
    registration.wake().unwrap();
    wait_drained(&pool);
    pool.shutdown().unwrap();
    for receipt in job.receipts.iter() {
        assert_eq!(receipt.load(Ordering::SeqCst), 1);
    }
    assert_eq!(job.independent.load(Ordering::SeqCst), 1);
    assert_eq!(exit.status(), RootProducerExitStatus::Exited);
}

#[test]
fn a_complete_turn_requires_the_actual_channel_end_before_becoming_completed() {
    use crate::root_result_session::turn_has_published_end;
    let channel = prefix_channel();
    assert!(!turn_has_published_end(
        RootProducerTurn::Complete,
        channel.snapshot().end_sequence
    ));
    let producer = channel.start_producer().unwrap();
    channel.request_finish().unwrap();
    channel.publish_end().unwrap();
    assert!(turn_has_published_end(
        RootProducerTurn::Complete,
        channel.snapshot().end_sequence
    ));
    assert!(!turn_has_published_end(
        RootProducerTurn::Idle,
        channel.snapshot().end_sequence
    ));
    assert!(producer.finish_encoder().is_none());
}

struct MetaWake {
    calls: Arc<AtomicUsize>,
    panic_payload: Option<(Arc<AtomicUsize>, Arc<AtomicUsize>)>,
}
impl Wake for MetaWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some((primary, secondary)) = &self.panic_payload {
            std::panic::panic_any(Opaque {
                dropped: primary.clone(),
                secondary: Some(secondary.clone()),
            });
        }
    }
}
fn metadata_waker(calls: Arc<AtomicUsize>) -> Waker {
    Waker::from(Arc::new(MetaWake {
        calls,
        panic_payload: None,
    }))
}
struct Secondary(Arc<AtomicUsize>);
impl Drop for Secondary {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
struct Opaque {
    dropped: Arc<AtomicUsize>,
    secondary: Option<Arc<AtomicUsize>>,
}
impl Drop for Opaque {
    fn drop(&mut self) {
        self.dropped.fetch_add(1, Ordering::SeqCst);
        if let Some(secondary) = &self.secondary {
            std::panic::panic_any(Secondary(secondary.clone()));
        }
    }
}
struct LastDrop {
    gate: Option<Arc<Gate>>,
    dropped: Arc<AtomicUsize>,
}
impl LastDrop {
    fn borrow(&self) {}
}
impl Drop for LastDrop {
    fn drop(&mut self) {
        if let Some(gate) = &self.gate {
            gate.enter();
        }
        self.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn reservation_withdrawal_proves_only_no_cpu_job_not_parent_construction_exit() {
    let (pool, budget) = pool(1);
    let reservation = reserve(&pool, &budget, EXIT).unwrap();
    let exit = reservation.exit_observation();
    assert_eq!(exit.status(), RootProducerExitStatus::Pending);
    let parent_dropped = Arc::new(AtomicUsize::new(0));
    let parent = LastDrop {
        gate: None,
        dropped: parent_dropped.clone(),
    };
    drop(reservation);
    assert_eq!(exit.status(), RootProducerExitStatus::NoJobInstalled);
    assert_ne!(exit.status(), RootProducerExitStatus::Exited);
    assert_eq!(
        parent_dropped.load(Ordering::SeqCst),
        0,
        "parent synchronous construction is still owned"
    );
    let next = reserve(&pool, &budget, EXIT).unwrap();
    drop(next);
    pool.shutdown().unwrap();
    drop(parent);
    assert_eq!(parent_dropped.load(Ordering::SeqCst), 1);
}
#[test]
fn shutdown_rejects_commit_and_returns_uninstalled_work_to_parent() {
    let (pool, budget) = pool(1);
    let reservation = reserve(&pool, &budget, EXIT).unwrap();
    let exit = reservation.exit_observation();
    pool.shutdown().unwrap();
    let dropped = Arc::new(AtomicUsize::new(0));
    let capture = LastDrop {
        gate: None,
        dropped: dropped.clone(),
    };
    let job: Arc<dyn RootProducerJob> = Arc::new(FakeJob {
        turn: Box::new(|| panic!("uninstalled work must never run")),
        cancel: Box::new(|| panic!("uninstalled work has no CPU cancel")),
        exit: Box::new(move || capture.borrow()),
    });
    let refusal = match reservation.commit(job) {
        Ok(_) => panic!("shutdown cannot install work"),
        Err(e) => e,
    };
    assert_eq!(refusal.cause, RootProducerControlFailure::Stopping);
    assert_eq!(exit.status(), RootProducerExitStatus::NoJobInstalled);
    assert_eq!(dropped.load(Ordering::SeqCst), 0);
    drop(refusal.work);
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
}
#[test]
fn installed_dormant_work_is_strong_and_budget_wake_does_not_activate_it() {
    let (pool, budget) = pool(1);
    let turns = Arc::new(AtomicUsize::new(0));
    let t = turns.clone();
    let dropped = Arc::new(AtomicUsize::new(0));
    let capture = LastDrop {
        gate: None,
        dropped: dropped.clone(),
    };
    let job: Arc<dyn RootProducerJob> = Arc::new(FakeJob {
        turn: Box::new(move || {
            t.fetch_add(1, Ordering::SeqCst);
            RootProducerTurn::Complete
        }),
        cancel: Box::new(|| {}),
        exit: Box::new(move || capture.borrow()),
    });
    let weak = Arc::downgrade(&job);
    let registration = install(&pool, &budget, EXIT, job);
    let exit = registration.exit_observation();
    for _ in 0..100 {
        registration.wake_handle().wake_active().unwrap();
    }
    assert!(weak.upgrade().is_some());
    assert_eq!(turns.load(Ordering::SeqCst), 0);
    drop(registration);
    pool.shutdown().unwrap();
    assert_eq!(turns.load(Ordering::SeqCst), 0);
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    assert!(weak.upgrade().is_none());
    assert_eq!(exit.status(), RootProducerExitStatus::Exited);
}
#[test]
fn registration_drop_only_requests_cancel_and_cpu_owner_calls_once_after_turn() {
    let (pool, budget) = pool(1);
    let gate = Arc::new(Gate::default());
    let inside = gate.clone();
    let cancelled = Arc::new(AtomicUsize::new(0));
    let c = cancelled.clone();
    let cleaned = Arc::new(AtomicUsize::new(0));
    let e = cleaned.clone();
    let job: Arc<dyn RootProducerJob> = Arc::new(FakeJob {
        turn: Box::new(move || {
            inside.enter();
            RootProducerTurn::Blocked
        }),
        cancel: Box::new(move || {
            c.fetch_add(1, Ordering::SeqCst);
        }),
        exit: Box::new(move || {
            e.fetch_add(1, Ordering::SeqCst);
        }),
    });
    let release = ReleaseGate(gate.clone());
    let registration = install(&pool, &budget, EXIT, job);
    let exit = registration.exit_observation();
    registration.wake().unwrap();
    gate.wait_entered();
    drop(registration);
    let before = cancelled.load(Ordering::SeqCst);
    gate.release();
    pool.shutdown().unwrap();
    drop(release);
    assert_eq!(
        before, 0,
        "foreign cancel must not run inside registration Drop"
    );
    assert_eq!(cancelled.load(Ordering::SeqCst), 1);
    assert_eq!(cleaned.load(Ordering::SeqCst), 1);
    assert_eq!(exit.status(), RootProducerExitStatus::Exited);
}
#[test]
fn completing_job_keeps_position_until_its_last_capture_actually_drops() {
    let (pool, budget) = pool(1);
    let turn_gate = Arc::new(Gate::default());
    let capture_gate = Arc::new(Gate::default());
    let dropped = Arc::new(AtomicUsize::new(0));
    let exit_calls = Arc::new(AtomicUsize::new(0));
    let calls = exit_calls.clone();
    let final_capture = LastDrop {
        gate: Some(capture_gate.clone()),
        dropped: dropped.clone(),
    };
    let turn = turn_gate.clone();
    let job: Arc<dyn RootProducerJob> = Arc::new(FakeJob {
        turn: Box::new(move || {
            turn.enter();
            RootProducerTurn::Complete
        }),
        cancel: Box::new(|| {}),
        exit: Box::new(move || {
            calls.fetch_add(1, Ordering::SeqCst);
            final_capture.borrow();
        }),
    });
    let _release_turn = ReleaseGate(turn_gate.clone());
    let _release_capture = ReleaseGate(capture_gate.clone());
    let registration = install(&pool, &budget, EXIT, job);
    let exit = registration.exit_observation();
    registration.wake().unwrap();
    turn_gate.wait_entered();
    turn_gate.release();
    capture_gate.wait_entered();
    let admission = match reserve(&pool, &budget, EXIT) {
        Ok(uninstalled) => {
            drop(uninstalled);
            Ok(())
        }
        Err(RootProducerReserveFailure::Control(cause)) => Err(cause),
        Err(e) => panic!("unexpected reserve failure: {e}"),
    };
    let pending = exit.status();
    capture_gate.release();
    let shutdown = pool.shutdown();
    shutdown.unwrap();
    assert_eq!(exit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    assert_eq!(pending, RootProducerExitStatus::Pending);
    assert_eq!(
        admission,
        Err(RootProducerControlFailure::Positions { limit: 1 })
    );
    assert_eq!(exit.status(), RootProducerExitStatus::Exited);
    drop(registration);
}
struct FaultJob {
    fault: usize,
    secondary: bool,
    turns: Arc<AtomicUsize>,
    cancelled: Arc<AtomicUsize>,
    phases: Arc<[AtomicUsize; 3]>,
    primary: Arc<AtomicUsize>,
    secondary_dropped: Arc<AtomicUsize>,
    work_dropped: Arc<AtomicUsize>,
}
impl FaultJob {
    fn fail(&self) {
        std::panic::panic_any(Opaque {
            dropped: self.primary.clone(),
            secondary: self.secondary.then(|| self.secondary_dropped.clone()),
        });
    }
}
impl RootProducerJob for FaultJob {
    fn turn(&self) -> RootProducerTurn {
        self.turns.fetch_add(1, Ordering::SeqCst);
        if self.fault == 0 {
            self.fail();
        }
        RootProducerTurn::Complete
    }
    fn cancel(&self) {
        self.cancelled.fetch_add(1, Ordering::SeqCst);
        if self.fault == 1 {
            self.fail();
        }
    }
    fn cleanup_step(
        &self,
        phase: u16,
        _predecessors: RootCleanupPredecessors,
        _completion: RootCleanupCompletion,
    ) -> RootCleanupProgress {
        self.phases[usize::from(phase)].fetch_add(1, Ordering::SeqCst);
        if self.fault == 2 && phase == 0 {
            self.fail();
        }
        RootCleanupProgress::Exited
    }
}
impl Drop for FaultJob {
    fn drop(&mut self) {
        self.work_dropped.fetch_add(1, Ordering::SeqCst);
    }
}
#[test]
fn turn_cancel_and_cleanup_panics_keep_real_work_credit_and_drain_safe_siblings() {
    const PLAN: RootCleanupPlan = RootCleanupPlan::new(&[0, 1, 2]);
    for fault in 0..3 {
        for secondary in [false, true] {
            let (pool, budget) = pool(2);
            let health = Arc::clone(&pool.core.health);
            assert!(health.is_healthy());
            let turns = Arc::new(AtomicUsize::new(0));
            let cancelled = Arc::new(AtomicUsize::new(0));
            let phases = Arc::new(std::array::from_fn(|_| AtomicUsize::new(0)));
            let primary = Arc::new(AtomicUsize::new(0));
            let secondary_dropped = Arc::new(AtomicUsize::new(0));
            let work_dropped = Arc::new(AtomicUsize::new(0));
            let job = Arc::new(FaultJob {
                fault,
                secondary,
                turns: turns.clone(),
                cancelled: cancelled.clone(),
                phases: phases.clone(),
                primary: primary.clone(),
                secondary_dropped: secondary_dropped.clone(),
                work_dropped: work_dropped.clone(),
            }) as Arc<dyn RootProducerJob>;
            let mut bad = Some(install(&pool, &budget, PLAN, job));
            let bad_exit = bad.as_ref().unwrap().exit_observation();
            let good_dropped = Arc::new(AtomicUsize::new(0));
            let capture = LastDrop {
                gate: None,
                dropped: good_dropped.clone(),
            };
            let (done, receiver) = mpsc::channel();
            let good: Arc<dyn RootProducerJob> = Arc::new(FakeJob {
                turn: Box::new(|| RootProducerTurn::Complete),
                cancel: Box::new(|| {}),
                exit: Box::new(move || {
                    capture.borrow();
                    done.send(()).unwrap();
                }),
            });
            let good = install(&pool, &budget, EXIT, good);
            let good_exit = good.exit_observation();
            if fault == 1 {
                drop(bad.take());
            } else {
                bad.as_ref().unwrap().wake().unwrap();
            }
            good.wake().unwrap();
            receiver.recv_timeout(WAIT).unwrap();
            wait_drained(&pool);
            assert_eq!(bad_exit.status(), RootProducerExitStatus::Unresolved);
            complete_new_job(&pool, &budget);
            pool.shutdown().unwrap();
            drop(bad);
            drop(good);
            assert!(health.is_healthy());
            assert_eq!(good_exit.status(), RootProducerExitStatus::Exited);
            assert_eq!(
                turns.load(Ordering::SeqCst),
                if fault == 1 { 0 } else { 1 },
                "normal turn must never replay after a fault"
            );
            for phase in phases.iter() {
                assert_eq!(
                    phase.load(Ordering::SeqCst),
                    1,
                    "all independent cleanup phases execute exactly once"
                );
            }
            assert_eq!(primary.load(Ordering::SeqCst), 1);
            assert_eq!(
                secondary_dropped.load(Ordering::SeqCst),
                0,
                "secondary payload must remain in original finite custody"
            );
            assert_eq!(
                work_dropped.load(Ordering::SeqCst),
                0,
                "unknown real work remains held by its original slot"
            );
            assert_eq!(good_dropped.load(Ordering::SeqCst), 1);
            assert!(matches!(
                reserve(&pool, &budget, EXIT),
                Err(RootProducerReserveFailure::Control(
                    RootProducerControlFailure::Stopping
                ))
            ));
            let metadata =
                root_exit_metadata_bytes(PLAN).unwrap() + root_exit_metadata_bytes(EXIT).unwrap();
            drop(pool);
            assert_retained_bytes(&budget, metadata);
            assert!(health.is_healthy());
        }
    }
}
#[test]
fn named_metadata_roles_share_one_runtime_waker_and_clear_preparation_on_handoff() {
    let (pool, budget) = pool(1);
    let registration = install(
        &pool,
        &budget,
        EXIT,
        Arc::new(FakeJob {
            turn: Box::new(|| RootProducerTurn::Complete),
            cancel: Box::new(|| {}),
            exit: Box::new(|| {}),
        }),
    );
    let exit = registration.exit_observation();
    let prep = Arc::new(AtomicUsize::new(0));
    let runtime = Arc::new(AtomicUsize::new(0));
    let pw = metadata_waker(prep.clone());
    let rw = metadata_waker(runtime.clone());
    assert_eq!(
        exit.poll(RootExitOwner::Preparation, &pw).unwrap(),
        RootProducerExitStatus::Pending
    );
    for _ in 0..novarocks_execution_types::root_result::MAX_ROOT_DRIVERS {
        assert_eq!(
            exit.poll(RootExitOwner::Runtime, &rw).unwrap(),
            RootProducerExitStatus::Pending
        );
    }
    exit.clear_preparation();
    registration.wake().unwrap();
    pool.shutdown().unwrap();
    assert_eq!(exit.status(), RootProducerExitStatus::Exited);
    assert_eq!(prep.load(Ordering::SeqCst), 0);
    assert_eq!(runtime.load(Ordering::SeqCst), 1);
    assert_eq!(
        exit.poll(RootExitOwner::Runtime, &rw).unwrap(),
        RootProducerExitStatus::Exited
    );
}
#[test]
fn a_second_runtime_factory_is_a_typed_metadata_fault_not_silent_overwrite() {
    let (pool, budget) = pool(1);
    let registration = install(
        &pool,
        &budget,
        EXIT,
        Arc::new(FakeJob {
            turn: Box::new(|| RootProducerTurn::Complete),
            cancel: Box::new(|| {}),
            exit: Box::new(|| {}),
        }),
    );
    let exit = registration.exit_observation();
    let first = metadata_waker(Arc::new(AtomicUsize::new(0)));
    let second = metadata_waker(Arc::new(AtomicUsize::new(0)));
    exit.poll(RootExitOwner::Runtime, &first).unwrap();
    assert_eq!(
        exit.poll(RootExitOwner::Runtime, &second),
        Err(RootExitWatchError::DifferentWaker)
    );
    registration.wake().unwrap();
    pool.shutdown().unwrap();
    assert!(exit.0.state.lock().unwrap().metadata_failed);
    assert_eq!(
        exit.status(),
        RootProducerExitStatus::Exited,
        "qualified metadata fault cannot undo proven physical work exit"
    );
}
#[test]
fn metadata_wake_panic_keeps_its_secondary_payload_without_reversing_physical_proof() {
    let (pool, budget) = pool(1);
    let dropped = Arc::new(AtomicUsize::new(0));
    let capture = LastDrop {
        gate: None,
        dropped: dropped.clone(),
    };
    let registration = install(
        &pool,
        &budget,
        EXIT,
        Arc::new(FakeJob {
            turn: Box::new(|| RootProducerTurn::Complete),
            cancel: Box::new(|| {}),
            exit: Box::new(move || capture.borrow()),
        }),
    );
    let exit = registration.exit_observation();
    let calls = Arc::new(AtomicUsize::new(0));
    let primary = Arc::new(AtomicUsize::new(0));
    let secondary = Arc::new(AtomicUsize::new(0));
    let waker = Waker::from(Arc::new(MetaWake {
        calls: calls.clone(),
        panic_payload: Some((primary.clone(), secondary.clone())),
    }));
    exit.poll(RootExitOwner::Runtime, &waker).unwrap();
    registration.wake().unwrap();
    let shutdown = pool.shutdown();
    shutdown.unwrap();
    assert_eq!(exit.status(), RootProducerExitStatus::Exited);
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(primary.load(Ordering::SeqCst), 1);
    assert_eq!(secondary.load(Ordering::SeqCst), 0);
}
#[test]
fn yield_round_robin_is_fair_and_repeated_queued_wakes_coalesce() {
    let (pool, _) = pool(3);
    let gate = Arc::new(Gate::default());
    let _release_on_exit = ReleaseGate(Arc::clone(&gate));
    let log = Arc::new(Mutex::new(Vec::new()));
    let (exited, receiver) = mpsc::channel();
    let mut jobs = Vec::new();
    let mut registrations = Vec::new();
    for id in 0..3 {
        let turns = AtomicUsize::new(0);
        let log = Arc::clone(&log);
        let gate = Arc::clone(&gate);
        let exited = exited.clone();
        let weak_core = Arc::downgrade(&pool.core);
        let job: Arc<dyn RootProducerJob> = Arc::new(FakeJob {
            turn: Box::new(move || {
                let ordinal = turns.fetch_add(1, Ordering::SeqCst);
                log.lock().unwrap().push(id);
                if id == 0 && ordinal == 0 {
                    gate.enter();
                }
                if ordinal == 0 {
                    RootProducerTurn::Yielded
                } else {
                    RootProducerTurn::Complete
                }
            }),
            cancel: Box::new(|| {}),
            exit: Box::new(move || {
                let core = weak_core.upgrade().unwrap();
                assert!(
                    core.state.try_lock().is_ok(),
                    "exit hook must run outside the pool lock"
                );
                exited.send(id).unwrap();
            }),
        });
        registrations.push(register(&pool, &job));
        jobs.push(job);
    }
    registrations[0].wake().unwrap();
    gate.wait_entered();
    registrations[1].wake().unwrap();
    registrations[2].wake().unwrap();
    for _ in 0..100 {
        registrations[1].wake().unwrap();
        registrations[2].wake().unwrap();
    }
    assert_eq!(pool.core.state.lock().unwrap().ready.len(), 2);
    gate.release();
    for _ in 0..3 {
        receiver.recv_timeout(WAIT).unwrap();
    }
    wait_drained(&pool);
    assert_eq!(log.lock().unwrap().as_slice(), &[0, 1, 2, 0, 1, 2]);
    assert!(pool.core.state.lock().unwrap().ready.is_empty());
    pool.shutdown().unwrap();
}

#[test]
fn wake_during_running_blocked_turn_is_not_lost() {
    let (pool, _) = pool(1);
    let gate = Arc::new(Gate::default());
    let _release_on_exit = ReleaseGate(Arc::clone(&gate));
    let inside = Arc::clone(&gate);
    let turns = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&turns);
    let (exited, receiver) = mpsc::channel();
    let job: Arc<dyn RootProducerJob> = Arc::new(FakeJob {
        turn: Box::new(move || {
            if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                inside.enter();
                RootProducerTurn::Blocked
            } else {
                RootProducerTurn::Complete
            }
        }),
        cancel: Box::new(|| {}),
        exit: Box::new(move || exited.send(()).unwrap()),
    });
    let registration = register(&pool, &job);
    registration.wake().unwrap();
    gate.wait_entered();
    let callback = registration.wake_handle();
    for _ in 0..100 {
        callback.wake_active().unwrap();
    }
    {
        let state = pool.core.state.lock().unwrap();
        assert!(state.ready.is_empty());
        assert!(state.slots[0].running && state.slots[0].woken);
    }
    gate.release();
    receiver.recv_timeout(WAIT).unwrap();
    wait_drained(&pool);
    assert_eq!(turns.load(Ordering::SeqCst), 2);
    pool.shutdown().unwrap();
}

#[test]
fn active_budget_wake_resumes_a_parked_blocked_job() {
    let (pool, _) = pool(1);
    let turns = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&turns);
    let (exited, receiver) = mpsc::channel();
    let job: Arc<dyn RootProducerJob> = Arc::new(FakeJob {
        turn: Box::new(move || {
            if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                RootProducerTurn::Blocked
            } else {
                RootProducerTurn::Complete
            }
        }),
        cancel: Box::new(|| {}),
        exit: Box::new(move || exited.send(()).unwrap()),
    });
    let registration = register(&pool, &job);
    registration.wake().unwrap();
    {
        let state = pool.core.state.lock().unwrap();
        let (state, _) = pool
            .core
            .changed
            .wait_timeout_while(state, WAIT, |state| {
                let slot = &state.slots[0];
                slot.running || slot.queued
            })
            .unwrap();
        assert!(state.slots[0].job.is_some());
        assert!(!state.slots[0].running && !state.slots[0].queued);
    }
    registration.wake_handle().wake_active().unwrap();
    receiver.recv_timeout(WAIT).unwrap();
    wait_drained(&pool);
    assert_eq!(turns.load(Ordering::SeqCst), 2);
    pool.shutdown().unwrap();
}

#[test]
fn local_configuration_rejects_invalid_pool_layouts() {
    for (threads, positions, stack) in [
        (0, 1, MIN_STACK),
        (1, 0, MIN_STACK),
        (usize::MAX, 1, MIN_STACK),
        (1, usize::MAX, MIN_STACK),
        (1, 1, MIN_STACK - 1),
        (1, 1, usize::MAX),
    ] {
        assert!(RootProducerLimits::try_new(threads, positions, stack).is_err());
    }
}

#[test]
fn larger_worker_layouts_complete_work_without_charging_result_retention() {
    let service = crate::worker_test_support::test_local_memory().create_service_observation();
    for (threads, positions, stack) in [
        (65, 1, MIN_STACK),
        (1, 4097, MIN_STACK),
        (1, 1, 8 * MIN_STACK + 1),
    ] {
        let limits = RootProducerLimits::try_new(threads, positions, stack).unwrap();
        assert_eq!(limits.stack_bytes(), stack);
        assert_eq!(
            limits.aligned_stack_bytes,
            stack.next_multiple_of(STACK_ALIGNMENT)
        );
        let budget = ResultRetainedBudget::new(NonZeroUsize::new(BUDGET).unwrap());
        let ResultWriteAdmission::Granted(held) = budget.try_reserve_process(BUDGET).unwrap()
        else {
            panic!("fresh result budget must be fully available");
        };
        let pool = RootProducerPool::start(
            test_activity(),
            crate::worker_test_support::test_worker_data_runtime()
                .handle()
                .clone(),
            limits,
            &service,
            Arc::new(ExecutionHealth::new()),
            budget.clone(),
        )
        .unwrap();
        assert_retained_bytes(&budget, BUDGET);
        drop(held);
        assert_retained_bytes(&budget, 0);
        assert_eq!(pool.handles.lock().unwrap().len(), threads);
        {
            let state = pool.core.state.lock().unwrap();
            assert_eq!(state.slots.len(), positions);
            assert_eq!(state.ready.capacity(), positions);
            assert_eq!(state.free.len(), positions);
        }
        let (sender, receiver) = mpsc::channel();
        let job = Arc::new(FakeJob {
            turn: Box::new(move || {
                sender.send(()).unwrap();
                RootProducerTurn::Complete
            }),
            cancel: Box::new(|| {}),
            exit: Box::new(|| {}),
        });
        let registration = install(&pool, &budget, EXIT, job);
        let exit = registration.exit_observation();
        registration.wake().unwrap();
        receiver.recv_timeout(WAIT).unwrap();
        wait_drained(&pool);
        pool.shutdown().unwrap();
        assert!(pool.handles.lock().unwrap().is_empty());
        assert_eq!(exit.status(), RootProducerExitStatus::Exited);
        drop(registration);
        drop(exit);
        assert_retained_bytes(&budget, 0);
    }
}

#[test]
fn partial_spawn_failure_stops_and_joins_the_already_started_workers() {
    let budget = ResultRetainedBudget::new(NonZeroUsize::new(BUDGET).unwrap());
    let health = Arc::new(ExecutionHealth::new());
    let observed_exit = Arc::new(AtomicUsize::new(0));
    let mut attempts = 0;
    let started = RootProducerPool::start_with_spawn(
        test_activity(),
        crate::worker_test_support::test_worker_data_runtime()
            .handle()
            .clone(),
        RootProducerLimits::try_new(3, 1, MIN_STACK).unwrap(),
        test_job_observation(),
        health.clone(),
        budget.clone(),
        |core, _| {
            attempts += 1;
            if attempts == 3 {
                return Err(std::io::Error::other("injected spawn failure"));
            }
            let observed_exit = observed_exit.clone();
            Ok(thread::spawn(move || {
                run(core);
                observed_exit.fetch_add(1, Ordering::SeqCst);
            }))
        },
    );
    let error = started.err().expect("partial spawn must refuse startup");
    assert!(error.contains("injected spawn failure"));
    assert_eq!(attempts, 3);
    assert_eq!(observed_exit.load(Ordering::SeqCst), 2);
    assert!(health.is_healthy());
    assert_retained_bytes(&budget, 0);
}

#[test]
fn wake_keeps_exact_core_arc_tail_after_shutdown_and_pool_owner_drop() {
    let (pool, budget) = pool(1);
    let job: Arc<dyn RootProducerJob> = Arc::new(FakeJob {
        turn: Box::new(|| RootProducerTurn::Complete),
        cancel: Box::new(|| {}),
        exit: Box::new(|| {}),
    });
    let registration = register(&pool, &job);
    let wake = registration.wake_handle();
    let pointer = wake.core.as_ptr();
    let header = Layout::new::<[std::sync::atomic::AtomicUsize; 2]>();
    let (inner, _) = header.extend(Layout::new::<Core>()).unwrap();
    assert_eq!(weak_core_backing_bytes(), inner.pad_to_align().size());
    assert!(weak_core_backing_bytes() >= std::mem::size_of::<Core>() + header.size());
    pool.shutdown().unwrap();
    drop(registration);
    drop(job);
    drop(pool);
    assert_eq!(wake.core.strong_count(), 0);
    assert!(wake.core.upgrade().is_none());
    assert_eq!(
        wake.core.as_ptr(),
        pointer,
        "Weak retains the Arc allocation without retaining Core's live value"
    );
    assert!(wake.wake_active().is_err());
    // The still-live wake retains the Root metadata grant.
    assert_retained_bytes(&budget, root_exit_metadata_bytes(EXIT).unwrap());
    let callback_alias = wake.clone();
    drop(wake);
    assert_eq!(callback_alias.core.as_ptr(), pointer);
    assert!(callback_alias.wake_active().is_err());
    drop(callback_alias);
    assert_retained_bytes(&budget, 0);
}

#[test]
fn shutdown_also_activates_dormant_jobs_for_cancel_cleanup() {
    let (pool, _) = pool(1);
    let cancelled = Arc::new(AtomicBool::new(false));
    let turn_flag = Arc::clone(&cancelled);
    let cancel_flag = Arc::clone(&cancelled);
    let (exited, receiver) = mpsc::channel();
    let job: Arc<dyn RootProducerJob> = Arc::new(FakeJob {
        turn: Box::new(move || {
            if turn_flag.load(Ordering::SeqCst) {
                RootProducerTurn::Complete
            } else {
                RootProducerTurn::Idle
            }
        }),
        cancel: Box::new(move || {
            cancel_flag.store(true, Ordering::SeqCst);
        }),
        exit: Box::new(move || exited.send(()).unwrap()),
    });
    let _registration = register(&pool, &job);
    let before = Instant::now();
    pool.shutdown().unwrap();
    assert!(before.elapsed() < WAIT);
    receiver.recv_timeout(WAIT).unwrap();
    assert!(cancelled.load(Ordering::SeqCst));
}

struct DropPanicJob {
    phases: Arc<AtomicUsize>,
    attempts: Arc<AtomicUsize>,
    primary: Arc<AtomicUsize>,
    secondary: Option<Arc<AtomicUsize>>,
}
impl RootProducerJob for DropPanicJob {
    fn turn(&self) -> RootProducerTurn {
        RootProducerTurn::Complete
    }
    fn cancel(&self) {}
    fn cleanup_step(
        &self,
        phase: u16,
        _predecessors: RootCleanupPredecessors,
        _completion: RootCleanupCompletion,
    ) -> RootCleanupProgress {
        assert_eq!(phase, 0);
        self.phases.fetch_add(1, Ordering::SeqCst);
        RootCleanupProgress::Exited
    }
}
impl Drop for DropPanicJob {
    fn drop(&mut self) {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        std::panic::panic_any(Opaque {
            dropped: self.primary.clone(),
            secondary: self.secondary.clone(),
        });
    }
}
#[test]
fn real_last_work_drop_panic_keeps_the_root_metadata_grant() {
    for secondary in [false, true] {
        let (pool, budget) = pool(1);
        let phases = Arc::new(AtomicUsize::new(0));
        let attempts = Arc::new(AtomicUsize::new(0));
        let primary = Arc::new(AtomicUsize::new(0));
        let secondary_count = Arc::new(AtomicUsize::new(0));
        let job: Arc<dyn RootProducerJob> = Arc::new(DropPanicJob {
            phases: phases.clone(),
            attempts: attempts.clone(),
            primary: primary.clone(),
            secondary: secondary.then(|| secondary_count.clone()),
        });
        let weak = Arc::downgrade(&job);
        let registration = install(&pool, &budget, EXIT, job);
        let exit = registration.exit_observation();
        registration.wake().unwrap();
        pool.shutdown().unwrap();
        assert!(pool.core.state.lock().unwrap().slots[registration.ticket.index].execution_failed);
        assert_eq!(phases.load(Ordering::SeqCst), 1);
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        assert_eq!(primary.load(Ordering::SeqCst), 1);
        assert_eq!(secondary_count.load(Ordering::SeqCst), 0);
        assert!(
            weak.upgrade().is_none(),
            "a consumed failed destructor cannot be resurrected"
        );
        assert_eq!(
            exit.status(),
            RootProducerExitStatus::Unresolved,
            "Weak loss is never an exit receipt"
        );
        drop(registration);
        drop(pool);
        assert_retained_bytes(&budget, root_exit_metadata_bytes(EXIT).unwrap());
    }
}
#[test]
fn duplicate_domain_phase_is_rejected_before_any_cpu_work_is_installed() {
    let (pool, budget) = pool(1);
    assert!(matches!(
        reserve(&pool, &budget, RootCleanupPlan::new(&[7, 7])),
        Err(RootProducerReserveFailure::DuplicatePhase(7))
    ));
    let reservation = reserve(&pool, &budget, EXIT).unwrap();
    let exit = reservation.exit_observation();
    drop(reservation);
    assert_eq!(exit.status(), RootProducerExitStatus::NoJobInstalled);
    pool.shutdown().unwrap();
}

#[test]
fn actual_exit_then_slot_reuse_rejects_old_generation_wakes() {
    const POSITIONS: usize = 4097;
    let (pool, budget) = pool(POSITIONS);
    let held: Vec<_> = (0..POSITIONS - 1)
        .map(|index| {
            let reserved = reserve(&pool, &budget, EXIT).unwrap();
            assert_eq!(reserved.ticket.index, index);
            reserved
        })
        .collect();
    let first = install(
        &pool,
        &budget,
        EXIT,
        Arc::new(FakeJob {
            turn: Box::new(|| RootProducerTurn::Complete),
            cancel: Box::new(|| {}),
            exit: Box::new(|| {}),
        }),
    );
    assert_eq!(first.ticket.index, POSITIONS - 1);
    assert!(pool.core.state.lock().unwrap().free.is_empty());
    assert!(matches!(
        reserve(&pool, &budget, EXIT),
        Err(RootProducerReserveFailure::Control(
            RootProducerControlFailure::Positions { limit: POSITIONS }
        ))
    ));
    let exit = first.exit_observation();
    let stale = first.wake_handle();
    first.wake().unwrap();
    {
        let state = pool.core.state.lock().unwrap();
        let (state, _) = pool
            .core
            .changed
            .wait_timeout_while(state, WAIT, |s| s.free.is_empty())
            .unwrap();
        assert_eq!(state.free.as_slice(), &[POSITIONS - 1]);
    }
    assert_eq!(exit.status(), RootProducerExitStatus::Exited);
    let turns = Arc::new(AtomicUsize::new(0));
    let t = turns.clone();
    let second = install(
        &pool,
        &budget,
        EXIT,
        Arc::new(FakeJob {
            turn: Box::new(move || {
                t.fetch_add(1, Ordering::SeqCst);
                RootProducerTurn::Complete
            }),
            cancel: Box::new(|| {}),
            exit: Box::new(|| {}),
        }),
    );
    assert_eq!(second.ticket.index, first.ticket.index);
    assert_eq!(second.ticket.generation, first.ticket.generation + 1);
    assert_eq!(
        stale.wake(),
        Err(RootProducerControlFailure::RegistrationExpired)
    );
    assert_eq!(
        stale.wake_active(),
        Err(RootProducerControlFailure::RegistrationExpired)
    );
    drop(first);
    assert_eq!(turns.load(Ordering::SeqCst), 0);
    drop(held);
    drop(second);
    pool.shutdown().unwrap();
    assert_eq!(turns.load(Ordering::SeqCst), 0);
}

#[test]
fn exhausted_generation_never_returns_to_the_free_index() {
    let (pool, budget) = pool(1);
    pool.core.state.lock().unwrap().slots[0].generation = u64::MAX - 1;
    let final_registration = reserve(&pool, &budget, EXIT).unwrap();
    assert_eq!(final_registration.ticket.generation, u64::MAX);
    drop(final_registration);
    assert!(pool.core.state.lock().unwrap().free.is_empty());
    assert!(matches!(
        reserve(&pool, &budget, EXIT),
        Err(RootProducerReserveFailure::Control(
            RootProducerControlFailure::Positions { limit: 1 }
        ))
    ));
    pool.shutdown().unwrap();
    assert_retained_bytes(&budget, 0);
}

#[test]
fn shutdown_cancels_live_turn_and_joins_before_disposing_service_storage() {
    let (pool, budget) = pool(2);
    let gate = Arc::new(Gate::default());
    let _release_on_exit = ReleaseGate(Arc::clone(&gate));
    let inside = Arc::clone(&gate);
    let cancelled = Arc::new(AtomicBool::new(false));
    let turn_flag = Arc::clone(&cancelled);
    let cancel_flag = Arc::clone(&cancelled);
    let (cancelled_sender, cancelled_receiver) = mpsc::channel();
    let (exited, exit_receiver) = mpsc::channel();
    let job: Arc<dyn RootProducerJob> = Arc::new(FakeJob {
        turn: Box::new(move || {
            if turn_flag.load(Ordering::SeqCst) {
                RootProducerTurn::Complete
            } else {
                inside.enter();
                RootProducerTurn::Blocked
            }
        }),
        cancel: Box::new(move || {
            cancel_flag.store(true, Ordering::SeqCst);
            let _ = cancelled_sender.send(());
        }),
        exit: Box::new(move || exited.send(()).unwrap()),
    });
    let registration = register(&pool, &job);
    registration.wake().unwrap();
    gate.wait_entered();
    let (done, done_receiver) = mpsc::channel();
    let owner = Arc::clone(&pool);
    let shutdown = thread::spawn(move || {
        owner.shutdown().unwrap();
        done.send(()).unwrap();
    });
    {
        let state = pool.core.state.lock().unwrap();
        let (state, _) = pool
            .core
            .changed
            .wait_timeout_while(state, WAIT, |s| !s.stopping)
            .unwrap();
        assert!(state.stopping);
    }
    assert!(
        !cancelled.load(Ordering::SeqCst),
        "CPU owner must not invoke cancel inside the running turn"
    );
    assert!(
        done_receiver.try_recv().is_err(),
        "join must await the still-running turn"
    );
    let metadata = root_exit_metadata_bytes(EXIT).unwrap();
    assert_retained_bytes(&budget, metadata);
    gate.release();
    cancelled_receiver.recv_timeout(WAIT).unwrap();
    exit_receiver.recv_timeout(WAIT).unwrap();
    done_receiver.recv_timeout(WAIT).unwrap();
    shutdown.join().unwrap();
    assert!(registration.wake().is_err());
    assert!(matches!(
        reserve(&pool, &budget, EXIT),
        Err(RootProducerReserveFailure::Control(
            RootProducerControlFailure::Stopping
        ))
    ));
    assert_retained_bytes(&budget, metadata);
    let weak_core = registration.core.clone();
    drop(pool);
    assert!(weak_core.upgrade().is_none());
    assert_retained_bytes(&budget, metadata);
    drop(registration);
    assert_retained_bytes(&budget, 0);
}

#[test]
fn pure_cancel_wake_does_not_run_foreign_cancel_inline_and_cpu_calls_once() {
    let (pool, budget) = pool(1);
    let gate = Arc::new(Gate::default());
    let inside = gate.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let c = calls.clone();
    let cleaned = Arc::new(AtomicUsize::new(0));
    let e = cleaned.clone();
    let job: Arc<dyn RootProducerJob> = Arc::new(FakeJob {
        turn: Box::new(move || {
            inside.enter();
            RootProducerTurn::Blocked
        }),
        cancel: Box::new(move || {
            c.fetch_add(1, Ordering::SeqCst);
        }),
        exit: Box::new(move || {
            e.fetch_add(1, Ordering::SeqCst);
        }),
    });
    let _release = ReleaseGate(gate.clone());
    let registration = install(&pool, &budget, EXIT, job);
    let exit = registration.exit_observation();
    registration.wake().unwrap();
    gate.wait_entered();
    let wake = registration.wake_handle();
    wake.request_cancel().unwrap();
    wake.request_cancel().unwrap();
    let before = calls.load(Ordering::SeqCst);
    gate.release();
    let shutdown = pool.shutdown();
    shutdown.unwrap();
    assert_eq!(
        before, 0,
        "metadata request cannot run a foreign cancel while CPU owner is gated"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(cleaned.load(Ordering::SeqCst), 1);
    assert_eq!(exit.status(), RootProducerExitStatus::Exited);
}
#[test]
fn reserved_cancel_request_survives_commit_without_running_normal_production() {
    let (pool, budget) = pool(1);
    let reservation = reserve(&pool, &budget, EXIT).unwrap();
    let exit = reservation.exit_observation();
    let wake = reservation.wake_handle();
    wake.request_cancel().unwrap();
    assert_eq!(exit.status(), RootProducerExitStatus::Pending);
    let calls = Arc::new(AtomicUsize::new(0));
    let c = calls.clone();
    let work: Arc<dyn RootProducerJob> = Arc::new(FakeJob {
        turn: Box::new(|| panic!("a reserved stop must enter cancel cleanup directly")),
        cancel: Box::new(move || {
            c.fetch_add(1, Ordering::SeqCst);
        }),
        exit: Box::new(|| {}),
    });
    let registration = match reservation.commit(work) {
        Ok(r) => r,
        Err(e) => panic!(
            "reserved stop still installs owned cleanup work: {}",
            e.cause
        ),
    };
    pool.shutdown().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(exit.status(), RootProducerExitStatus::Exited);
    drop(registration);
}

struct UnresolvedPhaseJob {
    data: Arc<Vec<u8>>,
    unresolved_phase: u16,
    turns: Arc<AtomicUsize>,
    phases: Arc<[AtomicUsize; 3]>,
    dropped: Arc<AtomicUsize>,
}
impl RootProducerJob for UnresolvedPhaseJob {
    fn turn(&self) -> RootProducerTurn {
        self.turns.fetch_add(1, Ordering::SeqCst);
        RootProducerTurn::Complete
    }
    fn cancel(&self) {}
    fn cleanup_step(
        &self,
        phase: u16,
        _predecessors: RootCleanupPredecessors,
        _completion: RootCleanupCompletion,
    ) -> RootCleanupProgress {
        assert_eq!(self.data.len(), 64 * 1024);
        assert!(self.data.iter().all(|byte| *byte == 151));
        self.phases[usize::from(phase)].fetch_add(1, Ordering::SeqCst);
        if phase == self.unresolved_phase {
            RootCleanupProgress::Unresolved
        } else {
            RootCleanupProgress::Exited
        }
    }
}
impl Drop for UnresolvedPhaseJob {
    fn drop(&mut self) {
        self.dropped.fetch_add(1, Ordering::SeqCst);
    }
}
#[test]
fn unresolved_cleanup_keeps_real_work_credit_and_drains_independent_owners() {
    const PLAN: RootCleanupPlan = RootCleanupPlan::new(&[0, 1, 2]);
    for unresolved_phase in 0..3 {
        let (pool, budget) = pool(2);
        let health = pool.execution_health();
        assert!(Arc::ptr_eq(&health, &pool.core.health));
        assert!(health.is_healthy());
        let data = Arc::new(vec![151u8; 64 * 1024]);
        let actual_data = Arc::downgrade(&data);
        let turns = Arc::new(AtomicUsize::new(0));
        let phases = Arc::new(std::array::from_fn(|_| AtomicUsize::new(0)));
        let dropped = Arc::new(AtomicUsize::new(0));
        let job: Arc<dyn RootProducerJob> = Arc::new(UnresolvedPhaseJob {
            data,
            unresolved_phase,
            turns: turns.clone(),
            phases: phases.clone(),
            dropped: dropped.clone(),
        });
        let actual_work = Arc::downgrade(&job);
        let bad = install(&pool, &budget, PLAN, job);
        let original_ticket = bad.ticket;
        let bad_exit = bad.exit_observation();
        let good_dropped = Arc::new(AtomicUsize::new(0));
        let capture = LastDrop {
            gate: None,
            dropped: good_dropped.clone(),
        };
        let (done, receiver) = mpsc::channel();
        let good = install(
            &pool,
            &budget,
            EXIT,
            Arc::new(FakeJob {
                turn: Box::new(|| RootProducerTurn::Complete),
                cancel: Box::new(|| {}),
                exit: Box::new(move || {
                    capture.borrow();
                    done.send(()).unwrap();
                }),
            }),
        );
        let good_exit = good.exit_observation();
        bad.wake().unwrap();
        good.wake().unwrap();
        receiver.recv_timeout(WAIT).unwrap();
        wait_drained(&pool);
        complete_new_job(&pool, &budget);
        pool.shutdown().unwrap();
        assert_eq!(bad_exit.status(), RootProducerExitStatus::Unresolved);
        assert_eq!(good_exit.status(), RootProducerExitStatus::Exited);
        assert_eq!(turns.load(Ordering::SeqCst), 1);
        for phase in phases.iter() {
            assert_eq!(
                phase.load(Ordering::SeqCst),
                1,
                "every independent once phase still executes"
            );
        }
        assert_eq!(dropped.load(Ordering::SeqCst), 0);
        assert_eq!(good_dropped.load(Ordering::SeqCst), 1);
        assert_eq!(actual_data.upgrade().unwrap().len(), 64 * 1024);
        {
            let state = pool.core.state.lock().unwrap();
            let slot = &state.slots[original_ticket.index];
            assert_eq!(slot.generation, original_ticket.generation);
            assert_eq!(slot.phase, Phase::Unresolved);
            assert!(!state.free.contains(&original_ticket.index));
            assert!(slot.execution_failed);
            assert!(Arc::ptr_eq(
                slot.job.as_ref().unwrap(),
                &actual_work.upgrade().unwrap()
            ));
            assert!(
                slot.faults.iter().all(Option::is_none),
                "a direct receipt does not fabricate a panic payload"
            );
        }
        drop(bad);
        drop(good);
        drop(pool);
        assert_eq!(actual_data.upgrade().unwrap()[0], 151);
        assert!(actual_work.upgrade().is_some());
        let metadata =
            root_exit_metadata_bytes(PLAN).unwrap() + root_exit_metadata_bytes(EXIT).unwrap();
        assert_retained_bytes(&budget, metadata);
        assert!(health.is_healthy());
        assert_eq!(dropped.load(Ordering::SeqCst), 0);
    }
}

/// Inject a lost queue position beyond all job-level catch boundaries.
#[cfg(unix)]
#[test]
fn root_thread_panic_stops_before_any_shutdown_join() {
    use novarocks_observation_markers::PROCESS_STOP;
    use std::os::unix::process::ExitStatusExt;
    const CHILD: &str = "NOVAROCKS_ROOT_WORKER_PANIC_CHILD";
    if std::env::var_os(CHILD).is_some() {
        let (pool, _) = pool(1);
        pool.core.state.lock().unwrap().ready.push_back(Ticket {
            index: usize::MAX,
            generation: 1,
        });
        pool.core.changed.notify_all();
        std::thread::park_timeout(WAIT);
        std::mem::forget(pool);
        panic!("worker panic was not detected before shutdown");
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
    assert_eq!(output.status.signal(), Some(libc::SIGABRT), "{log}");
    assert!(
        log.contains(&format!(
            "{PROCESS_STOP} category=shared_corruption component=root_producer_worker"
        )),
        "{log}"
    );
}

mod pending;
