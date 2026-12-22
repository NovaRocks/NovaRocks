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

//! Stage identity, generation reuse and parking are private to the Root pool.

use super::*;
use novarocks_execution::runtime::termination::Termination;
use novarocks_worker::{ManualClock, WorkerLocalActivity};
use prometheus::{Encoder, Registry, TextEncoder};

const PLAN: RootCleanupPlan = RootCleanupPlan::new(&[2, 3, 4]);
const TIMEOUT: Duration = Duration::from_millis(20);

struct Receipt(RootCleanupCompletion);
impl Drop for Receipt {
    fn drop(&mut self) {
        // A failed assertion must not deadlock the test pool's physical join.
        self.0.complete(RootCleanupProgress::Exited);
    }
}

struct PendingJob {
    early: bool,
    return_to: mpsc::Sender<Receipt>,
    calls: [AtomicUsize; 3],
    cancels: AtomicUsize,
}
impl RootProducerJob for PendingJob {
    fn turn(&self) -> RootProducerTurn {
        RootProducerTurn::Complete
    }
    fn cancel(&self) {
        self.cancels.fetch_add(1, Ordering::SeqCst);
    }
    fn cleanup_step(
        &self,
        phase: u16,
        predecessors: RootCleanupPredecessors,
        completion: RootCleanupCompletion,
    ) -> RootCleanupProgress {
        assert!(predecessors.all_exited());
        assert_eq!(
            self.calls[usize::from(phase - 2)].fetch_add(1, Ordering::SeqCst),
            0
        );
        if phase != 2 {
            return RootCleanupProgress::Exited;
        }
        let mut other_phase = completion.clone();
        other_phase.ordinal += 1;
        assert!(!other_phase.complete(RootCleanupProgress::Exited));
        assert!(!completion.complete(RootCleanupProgress::Pending));
        if self.early {
            assert!(completion.complete(RootCleanupProgress::Exited));
            assert!(!completion.complete(RootCleanupProgress::Unresolved));
        }
        self.return_to.send(Receipt(completion)).unwrap();
        RootCleanupProgress::Pending
    }
}

fn wait_parked(pool: &RootProducerPool, ticket: Ticket) {
    let state = pool.core.state.lock().unwrap();
    let (state, _) = pool
        .core
        .changed
        .wait_timeout_while(state, WAIT, |state| state.slots[ticket.index].running)
        .unwrap();
    let slot = &state.slots[ticket.index];
    assert_eq!(slot.generation, ticket.generation);
    assert_eq!(slot.phase, Phase::Cleanup);
    assert_eq!(slot.cleanup_result, Some(RootCleanupProgress::Pending));
    assert_eq!((slot.next_cleanup, slot.cleanup_exited_through), (0, 0));
    assert!(!slot.running && !slot.queued);
}

fn assert_counts(registry: &Registry, current: u32, total: u32) {
    let mut rendered = Vec::new();
    TextEncoder::new()
        .encode(&registry.gather(), &mut rendered)
        .unwrap();
    let rendered = String::from_utf8(rendered).unwrap();
    assert!(
        rendered.lines().any(|line| line
            == format!("novarocks_detached_work_current{{kind=\"root_producer\"}} {current}")),
        "{rendered}"
    );
    assert!(rendered.lines().any(|line| line == format!(
        "novarocks_detached_work_total{{kind=\"root_producer\",reason=\"deadline\"}} {total}"
    )), "{rendered}");
}

#[test]
fn one_pool_thread_accepts_early_and_parked_receipts_once_across_slot_reuse() {
    let clock = Arc::new(ManualClock::new());
    let activity = WorkerLocalActivity::with_clock(Termination::worker(TIMEOUT), clock.clone());
    let registry = Registry::new();
    activity.termination().register(&registry).unwrap();
    let budget = ResultRetainedBudget::new(NonZeroUsize::new(BUDGET).unwrap());
    let pool = RootProducerPool::start_with_spawn(
        activity.clone(),
        crate::execution_test_support::test_worker_runtime(),
        RootProducerLimits::try_new(1, 2, MIN_STACK).unwrap(),
        test_job_observation(),
        Arc::new(ExecutionHealth::new()),
        Some(budget.clone()),
        spawn_worker,
    )
    .unwrap();
    let task = prefix_channel().spec().task;
    let mut previous: Option<RootCleanupCompletion> = None;
    for early in [true, false] {
        let (tx, rx) = mpsc::channel();
        let job = Arc::new(PendingJob {
            early,
            return_to: tx,
            calls: Default::default(),
            cancels: AtomicUsize::new(0),
        });
        let registration = install(&pool, &budget, PLAN, job.clone());
        let ticket = registration.ticket;
        // Test credit has no Task metadata. Attach the original observation
        // at the same slot boundary as a production reservation.
        pool.core.state.lock().unwrap().slots[ticket.index].local_work =
            Some(activity.root_producer(task, ticket.index, ticket.generation));
        let exit = registration.exit_observation();
        registration.wake().unwrap();
        let receipt = rx.recv_timeout(WAIT).unwrap();
        if let Some(stale) = previous {
            wait_parked(&pool, ticket);
            assert_eq!(stale.ticket.index, ticket.index);
            assert_ne!(stale.ticket.generation, ticket.generation);
            assert!(!stale.complete(RootCleanupProgress::Unresolved));
            clock.advance(TIMEOUT / 2);
            registration.wake_handle().request_cancel().unwrap();
            registration.wake().unwrap();
            activity.observe_deadline();
            assert_counts(&registry, 0, 0);
            clock.advance(TIMEOUT / 2);
            activity.observe_deadline();
            assert_counts(&registry, 1, 1);
            assert!(!activity.has_active_local_work());
            wait_parked(&pool, ticket);
            assert_eq!(exit.status(), RootProducerExitStatus::Pending);
            assert_eq!(job.calls[1].load(Ordering::SeqCst), 0);

            // The original worker can finish another slot before the held
            // phase's release and without a second invocation of that phase.
            let next = install(
                &pool,
                &budget,
                EXIT,
                Arc::new(FakeJob {
                    turn: Box::new(|| RootProducerTurn::Complete),
                    cancel: Box::new(|| panic!("unexpected cancellation")),
                    exit: Box::new(|| {}),
                }),
            );
            let next_exit = next.exit_observation();
            next.wake().unwrap();
            let state = pool.core.state.lock().unwrap();
            let (state, _) = pool
                .core
                .changed
                .wait_timeout_while(state, WAIT, |state| {
                    state.slots[next.ticket.index].phase != Phase::Free
                })
                .unwrap();
            drop(state);
            assert_eq!(next_exit.status(), RootProducerExitStatus::Exited);
            wait_parked(&pool, ticket);
            assert!(receipt.0.complete(RootCleanupProgress::Exited));
        }
        assert!(!receipt.0.complete(RootCleanupProgress::Unresolved));
        wait_drained(&pool);
        assert_eq!(exit.status(), RootProducerExitStatus::Exited);
        assert_eq!(
            job.calls.each_ref().map(|n| n.load(Ordering::SeqCst)),
            [1, 1, 1]
        );
        assert_eq!(job.cancels.load(Ordering::SeqCst), usize::from(!early));
        assert_counts(&registry, 0, u32::from(!early));
        previous = Some(receipt.0.clone());
    }
    complete_new_job(&pool, &budget);
    pool.shutdown().unwrap();
}
