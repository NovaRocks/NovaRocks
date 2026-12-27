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

use super::super::stage_completion::tests::{Control, error, fixture, test_contract};
use super::*;
use crate::exec::pipeline::driver_step::WorkPages;
use crate::exec::{
    chunk::{ArrayNormalizationStep, ArrayPathStep},
    operators::hashjoin::{build_fixture_work as work, captured_graph},
    pipeline::operator::{ConstructionFailure, InputConstructionOwner},
};
use novarocks_connector_api::connector::{ENGINE_OUTPUT_POLICY, ScanOutputPolicy};
use novarocks_scalar_types::CompileControlError;
use std::{
    alloc::Layout,
    num::{NonZeroU32, NonZeroU64},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

fn turn_with_pages(rows: u32) -> DriverTurn {
    let pages = WorkPages::new(ScanOutputPolicy {
        max_rows: NonZeroU32::new(rows).unwrap(),
        ..ENGINE_OUTPUT_POLICY
    });
    DriverTurn::with_pages(NonZeroU64::MIN, pages)
}

#[test]
fn small_pages_keep_large_direct_and_hash_graphs_cooperative() {
    let (owner, tracker) = fixture();
    let work = work(owner.as_ref(), &tracker, &Control);
    let pages = vec![
        (0..4500).map(Some).collect(),
        (4500..9000).map(Some).collect(),
    ];
    for strings in [false, true] {
        let (graph, _) = captured_graph(&pages, strings, &work);
        let changed = Observable::new();
        let mut workers: Vec<_> = (0..3)
            .map(|_| KeyBuildWorker::new(&work, test_contract))
            .collect();
        let mut claimed = [false; 3];
        let mut finished = false;
        for _ in 0..1_000_000 {
            for (id, worker) in workers.iter_mut().enumerate() {
                let mut turn = turn_with_pages(5);
                let (calls, advances) = worker.key_work_facts();
                let step = worker.step(&graph, &changed, &mut turn, &work).unwrap();
                let (after_calls, after_advances) = worker.key_work_facts();
                assert!(after_calls - calls <= 5);
                assert!(after_advances - advances <= 1);
                claimed[id] |= worker.retained() > 0;
                match step {
                    KeyWorkerStep::Finished => {
                        finished = true;
                        break;
                    }
                    KeyWorkerStep::Blocked => {
                        // The actual source must register then recheck this
                        // original generation/predicate before waiting.
                        assert_eq!(worker.checked_blocked, worker.retained());
                    }
                    KeyWorkerStep::Progressed => {}
                }
            }
            if finished {
                break;
            }
        }
        assert!(finished);
        assert!(workers.iter().all(|worker| worker.retained() == 0));
        assert!(claimed.iter().all(|claimed| *claimed));
        if !strings {
            for phase in ["Init", "Mark", "Count", "Prefix", "Fill", "Assign"] {
                let workers = workers
                    .iter()
                    .enumerate()
                    .filter(|(_, worker)| {
                        worker.claim_phases().iter().any(|claimed| claimed == phase)
                    })
                    .map(|(id, _)| id)
                    .collect::<std::collections::BTreeSet<_>>();
                assert!(
                    workers.len() > 1,
                    "actual direct {phase} task claims: {workers:?}"
                );
            }
        }
        let (view, assignments) = graph.take_ready(&work).unwrap().unwrap().into_parts();
        assert_eq!(
            assignments
                .iter()
                .map(|chunk| chunk.matches().len())
                .sum::<usize>(),
            9000
        );
        assert!(view.partition_count() >= 1);
        assert!(graph.take_ready(&work).unwrap().is_none());
    }
}

#[test]
fn all_workers_can_hold_blocked_routes_without_starving_original_eager_merge_claims() {
    let (owner, tracker) = fixture();
    let work = work(owner.as_ref(), &tracker, &Control);
    let pages = vec![
        (0..3000).map(Some).collect(),
        (3000..6000).map(Some).collect(),
    ];
    let (graph, _) = captured_graph(&pages, true, &work);
    let changed = Arc::new(Observable::new());
    let wakes = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&wakes);
    let _subscription = changed.subscribe(Arc::new(move || {
        observed.fetch_add(1, Ordering::Relaxed);
    }));
    let mut workers: Vec<_> = (0..3)
        .map(|_| KeyBuildWorker::new(&work, test_contract))
        .collect();
    // First freeze the difficult state using the actual private K leases:
    // W original routes occupy W workers; no merge has been claimed yet.
    for worker in &mut workers {
        let BulkClaim::Step(task) = graph.claim(&work).unwrap() else {
            panic!("actual route lease required");
        };
        worker.retained.push(task);
        worker.observed = changed.generation();
    }
    for worker in &mut workers {
        let retained = &mut worker.retained[0];
        let mut blocked = false;
        for _ in 0..100_000 {
            match retained.advance(1, &work).unwrap() {
                StepAdvance::Blocked => {
                    blocked = true;
                    break;
                }
                StepAdvance::Progressed => {}
                StepAdvance::Done => {
                    panic!("frontier stress must block before this route completes")
                }
            }
        }
        assert!(blocked);
        worker.checked_blocked = 1;
    }
    assert!(graph.take_ready(&work).unwrap().is_none());

    // The first one-row page admits the eager merge and leaves its original
    // work in custody. Later pages must finish it even with all routes held.
    let worker = &mut workers[0];
    let policy = turn_with_pages(1).pages();
    let mut step = StepWork::default();
    assert_eq!(
        worker
            .step_with_delivery(
                &graph,
                &changed,
                policy,
                &mut step,
                &work,
                Default::default()
            )
            .unwrap(),
        KeyWorkerStep::Progressed
    );
    assert_eq!(step.visits(), 1);
    assert_eq!(worker.retained(), 2);
    assert_eq!(worker.key_work_facts(), (0, 0));

    for _ in 0..16 {
        let mut step = StepWork::default();
        assert_eq!(
            worker
                .step_with_delivery(
                    &graph,
                    &changed,
                    policy,
                    &mut step,
                    &work,
                    Default::default()
                )
                .unwrap(),
            KeyWorkerStep::Progressed
        );
        assert_eq!(step.visits(), 1);
        if wakes.load(Ordering::Relaxed) != 0 {
            break;
        }
    }
    assert_eq!(wakes.load(Ordering::Relaxed), 1);
    assert_eq!(worker.key_work_facts(), (2, 1));
    assert_eq!(worker.checked_blocked, 0);
    assert_eq!(worker.retained(), worker.claim_phases().len());

    let mut finished = false;
    for _ in 0..1_000_000 {
        for worker in &mut workers {
            let mut turn = turn_with_pages(7);
            let step = worker.step(&graph, &changed, &mut turn, &work).unwrap();
            if step == KeyWorkerStep::Finished {
                finished = true;
                break;
            }
        }
        if finished {
            break;
        }
    }
    assert!(finished);
    assert!(wakes.load(Ordering::Relaxed) > 0);
    let (_, assignments) = graph.take_ready(&work).unwrap().unwrap().into_parts();
    assert_eq!(
        assignments
            .iter()
            .map(|chunk| chunk.matches().len())
            .sum::<usize>(),
        6000
    );
}

#[test]
fn same_generation_wait_requires_a_complete_sweep_and_does_not_rescan() {
    let (owner, tracker) = fixture();
    let work = work(owner.as_ref(), &tracker, &Control);
    let pages = vec![
        (0..3000).map(Some).collect(),
        (3000..6000).map(Some).collect(),
    ];
    let (graph, _) = captured_graph(&pages, true, &work);
    let changed = Observable::new();
    let mut worker = KeyBuildWorker::new(&work, test_contract);
    for _ in 0..3 {
        let BulkClaim::Step(route) = graph.claim(&work).unwrap() else {
            panic!("original route lease required");
        };
        worker.retained.push(route);
    }
    for route in &mut worker.retained {
        let mut blocked = false;
        for _ in 0..100_000 {
            match route.advance(1, &work).unwrap() {
                StepAdvance::Blocked => {
                    blocked = true;
                    break;
                }
                StepAdvance::Progressed => {}
                StepAdvance::Done => panic!("test routes must block before completing"),
            }
        }
        assert!(blocked);
    }
    // Hold the actual eager work externally so the worker can observe Pending.
    let mut eager = Vec::new();
    loop {
        match graph.claim(&work).unwrap() {
            BulkClaim::Step(task) => eager.push(task),
            BulkClaim::Pending => break,
            BulkClaim::Finished => panic!("the retained routes still own live work"),
        }
    }
    assert!(!eager.is_empty());
    let policy = turn_with_pages(2).pages();
    let mut step = StepWork::default();
    assert_eq!(step.take(policy.rows(), 1), 1);
    assert_eq!(
        worker
            .step_with_delivery(
                &graph,
                &changed,
                policy,
                &mut step,
                &work,
                Default::default()
            )
            .unwrap(),
        KeyWorkerStep::Progressed
    );
    assert_eq!(step.remaining(policy.rows()), 0);
    assert_eq!(worker.checked_blocked, 1);
    assert_eq!(worker.key_work_facts(), (1, 0));

    let mut turn = turn_with_pages(1);
    for (checked, expected) in [(2, KeyWorkerStep::Progressed), (3, KeyWorkerStep::Blocked)] {
        assert_eq!(
            worker.step(&graph, &changed, &mut turn, &work).unwrap(),
            expected
        );
        assert_eq!(worker.checked_blocked, checked);
        assert_eq!(worker.key_work_facts(), (checked as u64, 0));
    }
    assert_eq!(
        worker.step(&graph, &changed, &mut turn, &work).unwrap(),
        KeyWorkerStep::Blocked
    );
    assert_eq!(worker.key_work_facts(), (3, 0));

    for mut task in eager {
        assert_eq!(task.advance(1, &work).unwrap(), StepAdvance::Done);
        let mut completed = task.finish().unwrap();
        graph.complete(&mut completed, &work).unwrap();
    }
    changed.notify_observers();
    let mut finished = false;
    for _ in 0..1_000_000 {
        if worker.step(&graph, &changed, &mut turn, &work).unwrap() == KeyWorkerStep::Finished {
            finished = true;
            break;
        }
    }
    assert!(finished);
    assert!(worker.key_work_facts().1 > 0);
    assert_eq!(worker.retained(), 0);
    assert!(graph.take_ready(&work).unwrap().is_some());
    assert!(graph.take_ready(&work).unwrap().is_none());
}

#[test]
fn one_row_page_claims_and_original_failure_precedes_cursor_drop() {
    let (owner, tracker) = fixture();
    let work = work(owner.as_ref(), &tracker, &Control);
    let (graph, _) = captured_graph(&[vec![Some(3); 1024]], true, &work);
    let changed = Observable::new();
    let mut worker = KeyBuildWorker::new(&work, test_contract);
    let mut turn = turn_with_pages(1);
    assert_eq!(
        worker.step(&graph, &changed, &mut turn, &work).unwrap(),
        KeyWorkerStep::Progressed
    );
    assert_eq!(worker.retained(), 1);
    let cause: ExecutionFailure = novarocks_functions::KernelFailure::DeadlineExceeded.into();
    assert_eq!(graph.fail(cause.clone()), cause);
    drop(worker);
    assert_eq!(graph.fail(test_contract("later cursor drop")), cause);
    match graph.take_ready(&work) {
        Err(actual) => assert_eq!(actual, cause),
        Ok(_) => panic!("failed original graph cannot publish Ready"),
    }
}

struct RefuseRetainedBacking<'a> {
    original: &'a dyn InputConstructionOwner,
    backing: Layout,
    refused: AtomicUsize,
}

impl InputConstructionOwner for RefuseRetainedBacking<'_> {
    fn storage_lifetime(&self) -> ValueTypeStorageLifetime {
        self.original.storage_lifetime()
    }

    fn request(&self, layout: Layout) -> Result<(), ConstructionFailure> {
        if layout == self.backing {
            self.refused.fetch_add(1, Ordering::Relaxed);
            return Err(ConstructionFailure::Control(
                CompileControlError::ResourceExhausted,
            ));
        }
        self.original.request(layout)
    }

    fn observe_opaque_upper_bound(&self, bytes: usize) -> Result<(), ConstructionFailure> {
        self.original.observe_opaque_upper_bound(bytes)
    }

    fn observe(
        &self,
        occurrence: usize,
        path: &[ArrayPathStep],
        step: ArrayNormalizationStep<'_>,
    ) -> Result<(), ConstructionFailure> {
        self.original.observe(occurrence, path, step)
    }
}

#[test]
fn retained_backing_refusal_precedes_drop_of_the_new_claim() {
    let (owner, tracker) = fixture();
    let normal = work(owner.as_ref(), &tracker, &Control);
    let (graph, _) = captured_graph(&[vec![Some(3); 1024]], true, &normal);
    let changed = Observable::new();
    let mut worker = KeyBuildWorker::new(&normal, test_contract);
    let growth =
        novarocks_scalar_types::owned_resources::vec::push_growth(&worker.retained).unwrap();
    let denying = RefuseRetainedBacking {
        original: owner.as_ref(),
        backing: growth.requested_backing.unwrap(),
        refused: AtomicUsize::new(0),
    };
    let refused = work(&denying, &tracker, &Control);
    let mut turn = turn_with_pages(2);
    let cause = ExecutionFailure::from(ConstructionFailure::Control(
        CompileControlError::ResourceExhausted,
    ));

    assert_eq!(
        error(worker.step(&graph, &changed, &mut turn, &refused)),
        cause
    );
    assert_eq!(denying.refused.load(Ordering::Relaxed), 1);
    assert_eq!(worker.claim_phases().len(), 1);
    assert_eq!(worker.retained(), 0);
    assert_eq!(error(graph.claim(&normal)), cause);
    assert_eq!(error(graph.take_ready(&normal)), cause);
}

#[test]
fn key_worker_cancel_retires_multiple_original_build_tasks_without_publication() {
    use crate::runtime::task::ExecutionFailureCause;
    use novarocks_functions::{KernelEvaluationControl, KernelFailure};
    use std::sync::atomic::AtomicBool;

    #[derive(Default)]
    struct CancelAtCheckpoint(AtomicBool);

    impl KernelEvaluationControl for CancelAtCheckpoint {
        fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
            if self.0.load(Ordering::Acquire) {
                return Err(KernelFailure::Cancelled);
            }
            Ok(())
        }

        fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
            panic!("cooperative key work does not wait inside a step");
        }
    }

    let (owner, tracker) = fixture();
    let control = CancelAtCheckpoint::default();
    let controlled = work(owner.as_ref(), &tracker, &control);
    let observer = work(owner.as_ref(), &tracker, &Control);
    let (graph, input) = captured_graph(
        &[vec![Some(3); 1024], vec![Some(17); 1024]],
        true,
        &controlled,
    );
    let changed = Observable::new();
    let mut workers: [_; 3] =
        std::array::from_fn(|_| KeyBuildWorker::new(&controlled, test_contract));
    for _ in 0..10_000 {
        for worker in &mut workers {
            let mut turn = turn_with_pages(1);
            assert!(
                worker
                    .step(&graph, &changed, &mut turn, &controlled)
                    .unwrap()
                    != KeyWorkerStep::Finished
            );
        }
        if workers
            .iter()
            .filter(|worker| worker.retained() > 0)
            .count()
            >= 2
        {
            break;
        }
    }
    assert!(
        workers
            .iter()
            .filter(|worker| worker.retained() > 0)
            .count()
            >= 2
    );
    assert!(tracker.current() > 0);
    let generation_before_cancel = changed.generation();
    control.0.store(true, Ordering::Release);

    let (worker, remaining_workers) = workers.split_first_mut().unwrap();
    let mut turn = turn_with_pages(1);
    let work_before = worker.key_work_facts();
    let cancelled = worker
        .step(&graph, &changed, &mut turn, &controlled)
        .unwrap_err();
    assert!(matches!(
        cancelled.cause(),
        ExecutionFailureCause::Kernel(KernelFailure::Cancelled)
    ));
    assert_eq!(worker.key_work_facts(), work_before);
    assert_ne!(changed.generation(), generation_before_cancel);
    for worker in remaining_workers {
        let work_before = worker.key_work_facts();
        let mut turn = turn_with_pages(1);
        let observed = worker
            .step(&graph, &changed, &mut turn, &controlled)
            .unwrap_err();
        assert!(observed.same_occurrence(&cancelled));
        assert_eq!(worker.key_work_facts(), work_before);
    }
    drop(workers);
    match graph.take_ready(&observer) {
        Err(observed) => assert!(observed.same_occurrence(&cancelled)),
        Ok(_) => panic!("the cancelled key graph cannot publish Ready"),
    }
    drop(graph);
    drop(input);
    drop(controlled);
    drop(observer);
    drop(owner);
    assert_eq!(
        tracker.current(),
        0,
        "all original task and page owners exited"
    );
}

// A retained Hash partition must resume before the worker claims more work.
// Use the actual Task pool, and compare every assignment after releasing it.
#[test]
fn hash_partition_keeps_its_claim_and_original_balance_when_repolled() {
    let pressure = crate::exec::pipeline::PressureTask::new(64 << 20);
    let pool = pressure.task.query().pool();
    let original_capacity = pool.capacity_bytes();
    let mut background = pressure.task.growth();
    background
        .set_bytes(novarocks_memory::MemoryTrackingContext::TASK_GUARANTEE_BYTES as u64)
        .unwrap();
    let (owner, tracker) = fixture();
    let work = work(owner.as_ref(), &tracker, &Control);
    let (graph, _) = captured_graph(&[(0..4096).map(Some).collect()], true, &work);
    let changed = Observable::new();
    let mut worker = KeyBuildWorker::new(&work, test_contract);
    let advance = |worker: &mut KeyBuildWorker| {
        pressure.growth_step(|ctx| {
            let publication = ctx.publication_memory();
            ctx.with_growth(None, |step, gate| {
                worker.step_with_growth(
                    &graph,
                    &changed,
                    turn_with_pages(127).pages(),
                    step,
                    &work,
                    publication,
                    gate,
                )
            })
            .unwrap()
        })
    };
    pool.publish_capacity_bytes(1);
    let mut parked = false;
    for _ in 0..100_000 {
        let (step, wait) = advance(&mut worker);
        if let Some(wait) = wait {
            assert!(matches!(
                wait.reason,
                crate::exec::pipeline::step::WaitReason::Memory
            ));
            let posted = pool.outstanding_growth_bytes() - background.remaining_bytes();
            assert!(posted > 0);
            let original = (worker.claim_phases().len(), worker.next, worker.retained());
            assert!(worker.resume_growth);
            assert!(advance(&mut worker).1.is_some());
            assert_eq!(
                original,
                (worker.claim_phases().len(), worker.next, worker.retained())
            );
            assert_eq!(
                (pool.outstanding_growth_bytes() - background.remaining_bytes()),
                posted
            );
            pool.publish_capacity_bytes(original_capacity);
            pressure.pump.dispatch();
            parked = true;
        }
        if step == KeyWorkerStep::Finished {
            break;
        }
    }
    assert!(parked);
    assert_eq!(
        (pool.outstanding_growth_bytes() - background.remaining_bytes()),
        0
    );
    let (_, assignments) = graph.take_ready(&work).unwrap().unwrap().into_parts();
    assert_eq!(
        assignments
            .iter()
            .map(|chunk| chunk.matches().len())
            .sum::<usize>(),
        4096
    );
    drop(background);
    pressure.runtime.shutdown_driver_execution().unwrap();
}
