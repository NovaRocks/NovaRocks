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
use novarocks_scalar_types::{CompileControlError, ValueTypeStorageLifetime};
use std::{
    alloc::Layout,
    num::{NonZeroU32, NonZeroU64},
    sync::atomic::Ordering,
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
        let mut workers: Vec<_> = (0..3).map(|_| KeyBuildWorker::default()).collect();
        let mut finished = false;
        for _ in 0..1_000_000 {
            for worker in &mut workers {
                let mut step = StepWork::default();
                let progress = worker
                    .step_with_delivery(
                        &graph,
                        &changed,
                        turn_with_pages(5).pages(),
                        &mut step,
                        &work,
                        Default::default(),
                    )
                    .unwrap();
                assert!(step.visits() <= 5);
                match progress {
                    KeyWorkerStep::Finished => {
                        finished = true;
                        break;
                    }
                    // Only a worker without a task waits for the others.
                    KeyWorkerStep::Blocked => assert_eq!(worker.retained(), 0),
                    KeyWorkerStep::Progressed => {}
                }
            }
            if finished {
                break;
            }
        }
        assert!(finished);
        assert!(workers.iter().all(|worker| worker.retained() == 0));
        let phases: &[&str] = if strings {
            &["HashRoute", "HashBuild"]
        } else {
            &["Init", "Mark", "Count", "Prefix", "Fill", "Assign"]
        };
        for phase in phases {
            let claimants = workers
                .iter()
                .filter(|worker| worker.claim_phases().iter().any(|claimed| claimed == phase))
                .count();
            assert!(claimants > 1, "{phase} tasks of {claimants} worker");
        }
        let (view, assignments) = graph.take_ready(&work).unwrap().unwrap().into_parts();
        assert_eq!(
            assignments.iter().map(|pairs| pairs.len()).sum::<usize>(),
            9000
        );
        assert!(view.partition_count() >= 1);
        assert!(graph.take_ready(&work).unwrap().is_none());
    }
}

#[test]
fn a_worker_without_a_claim_waits_for_a_new_generation() {
    let (owner, tracker) = fixture();
    let work = work(owner.as_ref(), &tracker, &Control);
    let pages = vec![
        (0..3000).map(Some).collect(),
        (3000..6000).map(Some).collect(),
    ];
    let (graph, _) = captured_graph(&pages, true, &work);
    let changed = Observable::new();
    let mut worker = KeyBuildWorker::default();
    // Another driver holds one route while this one finishes all the others.
    let BulkClaim::Step(mut held) = graph.claim(&work).unwrap() else {
        panic!("the first route is ready");
    };
    let mut turn = turn_with_pages(1000);
    let mut steps = 0;
    while worker.step(&graph, &changed, &mut turn, &work).unwrap() != KeyWorkerStep::Blocked {
        steps += 1;
        assert!(steps < 100);
    }
    let facts = worker.key_work_facts();
    assert!(facts.1 > 0);
    let generation = changed.generation();
    for _ in 0..3 {
        assert_eq!(
            worker.step(&graph, &changed, &mut turn, &work).unwrap(),
            KeyWorkerStep::Blocked
        );
    }
    assert_eq!(worker.key_work_facts(), facts);
    assert_eq!(changed.generation(), generation);
    assert!(graph.take_ready(&work).unwrap().is_none());

    assert_eq!(held.advance(1, &work).unwrap(), StepAdvance::Done);
    let mut completed = held.finish().unwrap();
    graph.complete(&mut completed, &work).unwrap();
    changed.notify_observers();
    while worker.step(&graph, &changed, &mut turn, &work).unwrap() != KeyWorkerStep::Finished {
        steps += 1;
        assert!(steps < 100);
    }
    assert_eq!(worker.retained(), 0);
    let (_, assignments) = graph.take_ready(&work).unwrap().unwrap().into_parts();
    assert_eq!(
        assignments.iter().map(|pairs| pairs.len()).sum::<usize>(),
        6000
    );
}

#[test]
fn one_row_steps_progress_and_an_original_failure_precedes_the_retained_task() {
    let (owner, tracker) = fixture();
    let work = work(owner.as_ref(), &tracker, &Control);
    let (graph, _) = captured_graph(&[vec![Some(3); 1024]], true, &work);
    let changed = Observable::new();
    let mut worker = KeyBuildWorker::default();
    let mut turn = turn_with_pages(1);
    let mut steps = 0;
    while worker.retained() == 0 {
        assert_eq!(
            worker.step(&graph, &changed, &mut turn, &work).unwrap(),
            KeyWorkerStep::Progressed
        );
        steps += 1;
        assert!(
            steps <= 1025,
            "every step routes a row until a partition starts"
        );
    }
    let cause: ExecutionFailure = novarocks_functions::KernelFailure::DeadlineExceeded.into();
    assert_eq!(graph.fail(cause.clone()), cause);
    drop(worker);
    assert_eq!(graph.fail(test_contract("later cursor drop")), cause);
    match graph.take_ready(&work) {
        Err(actual) => assert_eq!(actual, cause),
        Ok(_) => panic!("failed original graph cannot publish Ready"),
    }
}

struct RefuseAll<'a>(&'a dyn InputConstructionOwner);

impl InputConstructionOwner for RefuseAll<'_> {
    fn storage_lifetime(&self) -> ValueTypeStorageLifetime {
        self.0.storage_lifetime()
    }

    fn request(&self, _: Layout) -> Result<(), ConstructionFailure> {
        Err(ConstructionFailure::Control(
            CompileControlError::ResourceExhausted,
        ))
    }

    fn observe_opaque_upper_bound(&self, bytes: usize) -> Result<(), ConstructionFailure> {
        self.0.observe_opaque_upper_bound(bytes)
    }

    fn observe(
        &self,
        occurrence: usize,
        path: &[ArrayPathStep],
        step: ArrayNormalizationStep<'_>,
    ) -> Result<(), ConstructionFailure> {
        self.0.observe(occurrence, path, step)
    }
}

#[test]
fn a_refused_allocation_fails_the_graph_and_wakes_waiting_drivers() {
    let (owner, tracker) = fixture();
    let normal = work(owner.as_ref(), &tracker, &Control);
    let (graph, _) = captured_graph(&[vec![Some(3); 1024]], true, &normal);
    let changed = Observable::new();
    let generation = changed.generation();
    let mut worker = KeyBuildWorker::default();
    let refusing = RefuseAll(owner.as_ref());
    let refused = work(&refusing, &tracker, &Control);
    let cause = ExecutionFailure::from(ConstructionFailure::Control(
        CompileControlError::ResourceExhausted,
    ));

    assert_eq!(
        error(worker.step(&graph, &changed, &mut turn_with_pages(2), &refused)),
        cause
    );
    assert_eq!(worker.key_work_facts(), (0, 0));
    assert_ne!(changed.generation(), generation);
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
    let mut workers: [_; 3] = std::array::from_fn(|_| KeyBuildWorker::default());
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
// Use the actual Task pool, let another driver build the other partitions, and
// count every pair after releasing it.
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
    let mut worker = KeyBuildWorker::default();
    let mut other = KeyBuildWorker::default();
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
            let original = (worker.claim_phases().len(), worker.retained());
            assert_eq!(original.1, 1);
            assert!(advance(&mut worker).1.is_some());
            assert_eq!(original, (worker.claim_phases().len(), worker.retained()));
            assert_eq!(
                (pool.outstanding_growth_bytes() - background.remaining_bytes()),
                posted
            );
            if !parked {
                let mut turn = turn_with_pages(4096);
                while other.step(&graph, &changed, &mut turn, &work).unwrap()
                    != KeyWorkerStep::Blocked
                {}
                assert!(
                    other
                        .claim_phases()
                        .iter()
                        .all(|phase| phase == "HashBuild")
                );
                assert!(!other.claim_phases().is_empty());
                assert!(graph.take_ready(&work).unwrap().is_none());
            }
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
        assignments.iter().map(|pairs| pairs.len()).sum::<usize>(),
        4096
    );
    drop(background);
    pressure.runtime.shutdown_driver_execution().unwrap();
}
