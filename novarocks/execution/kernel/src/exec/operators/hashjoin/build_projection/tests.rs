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

use super::super::{
    build_csr::tests::{captured_graph, captured_graph_for},
    build_pages::tests::work,
    join_completion::tests::{Control, fixture},
};
use super::*;
use novarocks_connector_api::connector::{ENGINE_OUTPUT_POLICY, ScanOutputPolicy};
use std::{
    collections::BTreeSet,
    num::{NonZeroU32, NonZeroU64},
};

fn test_turn(rows: u32) -> DriverTurn {
    let pages = WorkPages::new(ScanOutputPolicy {
        max_rows: NonZeroU32::new(rows).unwrap(),
        ..ENGINE_OUTPUT_POLICY
    });
    DriverTurn::with_pages(NonZeroU64::MIN, pages)
}

#[test]
fn one_projection_composes_real_k_ready_with_csr_before_unique_publication() {
    let (owner, tracker) = fixture();
    let work = work(owner.as_ref(), &tracker, &Control);
    let pages = vec![
        (0..1800)
            .map(|i| if i % 11 == 0 { None } else { Some(i % 151) })
            .collect(),
        vec![],
        (0..1700).map(|i| Some(i % 151)).collect(),
    ];
    for strings in [false, true] {
        let (graph, rows) = captured_graph(&pages, strings, &work);
        let build = ProjectionBuild::from_graph(
            graph,
            rows,
            ProjectionKind::Ordinary,
            NonZeroUsize::new(3).unwrap(),
            Arc::new(Observable::new()),
            &work,
        )
        .unwrap();
        let mut workers: Vec<_> = (0..3).map(|_| ProjectionWorker::new()).collect();
        let mut seen_csr = false;
        let mut all_finished = false;
        for _ in 0..1_000_000 {
            let mut finished = 0;
            for worker in &mut workers {
                let mut turn = test_turn(11);
                let step = worker.step(&build, &mut turn, &work).unwrap();
                seen_csr |= matches!(&*build.phase().unwrap(), Phase::Csr { .. });
                if step == ProjectionStep::Finished {
                    finished += 1;
                } else if !matches!(&*build.phase().unwrap(), Phase::Ready(_)) {
                    assert!(
                        build.take_ready().unwrap().is_none(),
                        "no fake ready during K/CSR work"
                    );
                }
            }
            if finished == 3 {
                all_finished = true;
                break;
            }
        }
        assert!(seen_csr);
        assert!(all_finished);
        let ready = build.take_ready().unwrap().unwrap();
        assert!(build.take_ready().unwrap().is_none());
        drop(workers);
        drop(build);
        let groups = ready.groups.unwrap();
        let expected = pages
            .iter()
            .flatten()
            .enumerate()
            .filter_map(|(row, value)| value.map(|_| row))
            .collect::<BTreeSet<_>>();
        let actual = (0..groups.row_count())
            .map(|position| groups.row(position).unwrap())
            .collect::<BTreeSet<_>>();
        assert_eq!(actual, expected);
        assert_eq!(ready.view.purpose(), IndexPurpose::KeyIds);
    }
}

#[test]
fn presence_only_uses_k_presence_ready_without_fabricated_csr() {
    let (owner, tracker) = fixture();
    let work = work(owner.as_ref(), &tracker, &Control);
    for pages in [
        vec![vec![]],
        vec![vec![None; 10]],
        vec![vec![Some(2); 1000]],
    ] {
        let (graph, rows) = captured_graph_for(&pages, true, IndexPurpose::PresenceOnly, &work);
        let build = ProjectionBuild::from_graph(
            graph,
            rows,
            ProjectionKind::Ordinary,
            NonZeroUsize::new(3).unwrap(),
            Arc::new(Observable::new()),
            &work,
        )
        .unwrap();
        let mut workers: Vec<_> = (0..3).map(|_| ProjectionWorker::new()).collect();
        let mut finished = false;
        for _ in 0..1_000_000 {
            for worker in &mut workers {
                let mut turn = test_turn(11);
                if worker.step(&build, &mut turn, &work).unwrap() == ProjectionStep::Finished {
                    finished = true;
                    break;
                }
                assert!(!matches!(&*build.phase().unwrap(), Phase::Csr { .. }));
            }
            if finished {
                break;
            }
        }
        assert!(finished);
        let ready = build.take_ready().unwrap().unwrap();
        assert!(ready.groups.is_none());
        assert_eq!(ready.view.purpose(), IndexPurpose::PresenceOnly);
    }
}

#[test]
fn normal_global_withdrawal_retires_real_csr_cursors_without_ready_or_failure() {
    let (owner, tracker) = fixture();
    let work = work(owner.as_ref(), &tracker, &Control);
    let (graph, rows) = captured_graph(&[vec![Some(4); 1500]], false, &work);
    let build = ProjectionBuild::from_graph(
        graph,
        rows,
        ProjectionKind::Ordinary,
        NonZeroUsize::new(3).unwrap(),
        Arc::new(Observable::new()),
        &work,
    )
    .unwrap();
    let mut workers: Vec<_> = (0..3).map(|_| ProjectionWorker::new()).collect();
    let mut pending = false;
    for _ in 0..1_000_000 {
        for worker in &mut workers {
            // Keys assigned from larger segments leave CSR ranges that a
            // smaller step cannot finish.
            let keys = matches!(&*build.phase().unwrap(), Phase::Keys(_));
            let mut turn = test_turn(if keys { 1024 } else { 3 });
            worker.step(&build, &mut turn, &work).unwrap();
            pending |= worker.csr.is_some();
        }
        if pending {
            break;
        }
    }
    assert!(pending);
    build.retire().unwrap();
    for worker in &mut workers {
        let mut turn = test_turn(3);
        assert_eq!(
            worker.step(&build, &mut turn, &work).unwrap(),
            ProjectionStep::Retired
        );
        assert!(worker.csr.is_none());
    }
    drop(workers);
    assert!(build.take_ready().unwrap().is_none());
    assert!(matches!(&*build.phase().unwrap(), Phase::Retired));
}

#[test]
fn normal_withdrawal_between_projection_snapshot_and_k_claim_is_not_failure() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct WithdrawBeforeKClaim<'a> {
        build: &'a ProjectionBuild,
        checkpoints: AtomicUsize,
    }
    impl novarocks_functions::KernelEvaluationControl for WithdrawBeforeKClaim<'_> {
        fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
            if self.checkpoints.fetch_add(1, Ordering::Relaxed) == 1 {
                // ProjectionWorker has borrowed the actual K graph. Withdraw
                // at KeyBuildWorker's entry, before it claims from that graph.
                // The original K graph authors its own cancellation receipt.
                self.build.retire().unwrap();
            }
            Ok(())
        }
        fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
            panic!("deterministic withdrawal does not sleep")
        }
    }

    let (owner, tracker) = fixture();
    let initial_work = work(owner.as_ref(), &tracker, &Control);
    for strings in [false, true] {
        let pages = vec![(0..4001).map(|i| Some(i % 51)).collect()];
        let (graph, rows) = captured_graph(&pages, strings, &initial_work);
        let build = ProjectionBuild::from_graph(
            graph,
            rows,
            ProjectionKind::Ordinary,
            NonZeroUsize::new(3).unwrap(),
            Arc::new(Observable::new()),
            &initial_work,
        )
        .unwrap();
        let mut worker = ProjectionWorker::new();
        let control = WithdrawBeforeKClaim {
            build: &build,
            checkpoints: AtomicUsize::new(0),
        };
        let withdrawing_work = work(owner.as_ref(), &tracker, &control);
        let mut turn = test_turn(11);
        assert_eq!(
            worker.step(&build, &mut turn, &withdrawing_work).unwrap(),
            ProjectionStep::Retired
        );
        assert!(control.checkpoints.load(Ordering::Relaxed) >= 2);
        assert!(matches!(&*build.phase().unwrap(), Phase::Retired));
        worker.retire_owned(&build).unwrap();
        assert_eq!(worker.keys.retained(), 0);
        assert!(build.take_ready().unwrap().is_none());
    }
}

#[test]
fn withdrawing_retained_k_work_preserves_control_and_any_earlier_failure() {
    let (owner, tracker) = fixture();
    let work = work(owner.as_ref(), &tracker, &Control);
    for failed_before_withdrawal in [false, true] {
        let pages = vec![(0..4001).map(|i| Some(i % 51)).collect()];
        let (graph, rows) = captured_graph(&pages, false, &work);
        let build = ProjectionBuild::from_graph(
            graph,
            rows,
            ProjectionKind::Ordinary,
            NonZeroUsize::new(3).unwrap(),
            Arc::new(Observable::new()),
            &work,
        )
        .unwrap();
        let graph = match &*build.phase().unwrap() {
            Phase::Keys(graph) => Arc::clone(graph),
            _ => panic!("the original K graph is installed"),
        };
        let mut worker = ProjectionWorker::new();
        let mut turn = test_turn(2);
        worker.step(&build, &mut turn, &work).unwrap();
        assert!(worker.keys.retained() > 0);
        let original: ExecutionFailure = KernelFailure::DeadlineExceeded.into();
        if failed_before_withdrawal {
            assert_eq!(graph.fail(original.clone()), original);
            assert_eq!(build.retire().unwrap_err(), original);
        } else {
            build.retire().unwrap();
            worker.retire_owned(&build).unwrap();
        }
        drop(worker);
        let actual = graph
            .take_ready(&work)
            .err()
            .expect("K did not publish Ready");
        if failed_before_withdrawal {
            assert_eq!(actual, original);
        } else {
            assert!(matches!(
                actual.cause(),
                ExecutionFailureCause::Kernel(KernelFailure::Cancelled)
            ));
            assert!(build.take_ready().unwrap().is_none());
        }
    }
}

// The two CSR domains contain 3 * distinct keys and one row per input.
// A competing worker observes a graph dependency throughout each reservation.
#[test]
fn csr_growth_holds_each_transition_until_its_original_worker_resumes() {
    let pressure = crate::exec::pipeline::PressureTask::new(64 << 20);
    let stage = pressure.task.open_child("HashBuilderOperator").unwrap();
    let pool = pressure.task.query().pool();
    let original_capacity = pool.capacity_bytes();
    let mut background = pressure.task.growth();
    background
        .set_bytes(novarocks_memory::MemoryTrackingContext::TASK_GUARANTEE_BYTES as u64)
        .unwrap();
    let (owner, tracker) = fixture();
    let work = work(owner.as_ref(), &tracker, &Control);
    let (graph, rows) = captured_graph(&[(0..1024).map(Some).collect()], false, &work);
    let build = ProjectionBuild::from_graph(
        graph,
        rows,
        ProjectionKind::Ordinary,
        NonZeroUsize::new(2).unwrap(),
        Arc::new(Observable::new()),
        &work,
    )
    .unwrap();
    let mut worker = ProjectionWorker::new();
    let mut peer = ProjectionWorker::new();
    let advance = |worker: &mut ProjectionWorker| {
        pressure.growth_step(|ctx| {
            let publication = ctx.publication_memory();
            ctx.with_growth(Some(&stage), |step, gate| {
                worker.step_with_growth(
                    &build,
                    test_turn(128).pages(),
                    step,
                    &work,
                    publication,
                    gate,
                )
            })
            .unwrap()
        })
    };
    let mut posted = vec![];
    for _ in 0..100_000 {
        pool.publish_capacity_bytes(1);
        let (step, wait) = advance(&mut worker);
        if wait.is_some() {
            assert!(worker.growth.is_some());
            let bytes = pool.outstanding_growth_bytes() - background.remaining_bytes();
            posted.push(bytes);
            let (other, wait) = advance(&mut peer);
            assert_eq!(other, ProjectionStep::Blocked);
            assert!(wait.is_none());
            assert!(advance(&mut worker).1.is_some());
            assert_eq!(
                (pool.outstanding_growth_bytes() - background.remaining_bytes()),
                bytes
            );
            pool.publish_capacity_bytes(original_capacity);
            pressure.pump.dispatch();
            assert!(advance(&mut worker).1.is_none());
            assert!(worker.growth.is_none());
            assert_eq!(
                (pool.outstanding_growth_bytes() - background.remaining_bytes()),
                0
            );
        }
        if step == ProjectionStep::Finished {
            break;
        }
    }
    let tails = 2 * novarocks_memory::attribution::ATTRIBUTION_TOKEN_BYTES as u64;
    let bytes = (1024 * size_of::<usize>()) as u64;
    assert_eq!(posted, [3 * bytes + tails, bytes + tails]);
    assert_eq!(
        build
            .take_ready()
            .unwrap()
            .unwrap()
            .groups
            .unwrap()
            .row_count(),
        1024
    );
    drop(background);
    pressure.runtime.shutdown_driver_execution().unwrap();
}
