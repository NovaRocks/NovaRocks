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

//! How a step pays for captured pages, and which work a claim waits for.
use super::super::super::route::tests::{Fixture, StopAfter};
use super::*;
use novarocks_connector_api::connector::{ENGINE_OUTPUT_POLICY, ScanOutputPolicy};
use std::num::NonZeroU32;

fn work_pages(rows: u32) -> WorkPages {
    WorkPages::new(ScanOutputPolicy {
        max_rows: NonZeroU32::new(rows).unwrap(),
        ..ENGINE_OUTPUT_POLICY
    })
}

/// Keys too far apart for direct integer storage.
fn sparse(rows: std::ops::Range<i64>) -> Vec<Option<i64>> {
    rows.map(|row| Some(row * 1_000_003_000)).collect()
}

fn hash_graph(
    fixture: &Fixture,
    pages: &[usize],
    workers: usize,
    ports: &DirectWork<'_>,
) -> BulkBuildGraph {
    let mut next = 0;
    let pages: Vec<_> = pages
        .iter()
        .map(|&rows| {
            let start = next;
            next += rows as i64;
            sparse(start..next)
        })
        .collect();
    let pages: Vec<&[Option<i64>]> = pages.iter().map(Vec::as_slice).collect();
    let input = fixture.capture(&[&pages], NullPolicy::Equal, IndexPurpose::KeyIds, None);
    let graph = BulkBuildGraph::begin(input, NonZeroUsize::new(workers).unwrap(), ports).unwrap();
    assert_eq!(graph.phase().unwrap(), Phase::HashRoute);
    graph
}

fn complete(graph: &BulkBuildGraph, task: BulkBuildStep, ports: &DirectWork<'_>) {
    graph.complete(&mut finish(task, ports), ports).unwrap();
}

#[test]
fn a_step_claims_whole_pages_it_can_pay_for_and_cuts_only_larger_pages() {
    let fixture = Fixture::new();
    let ports = fixture.work();
    let graph = hash_graph(&fixture, &[3000, 5000, 400, 9000, 0], 8, &ports);
    let pages = work_pages(8192);

    // The first page stays whole for a step that can pay for it.
    let mut short = StepWork::default();
    short.take(8192, 5193);
    let refused = graph.claim_with_delivery(&ports, Default::default(), pages, &mut short);
    assert!(refused.unwrap().is_none());
    assert_eq!(short.visits(), 5193);

    let mut tasks = Vec::new();
    let mut paid = Vec::new();
    loop {
        let mut step = StepWork::default();
        let claim = graph
            .claim_with_delivery(&ports, Default::default(), pages, &mut step)
            .unwrap()
            .expect("a fresh step pays for the next range");
        let Claim::Step(task) = claim else {
            break;
        };
        paid.push(step.visits());
        tasks.push(task);
    }
    // The empty page costs one visit next to the last 808 rows.
    assert_eq!(paid, [8000, 400, 8192, 809]);
    for mut task in tasks.into_iter().rev() {
        // The claiming step paid, so the task needs no further allowance.
        assert!(task.advance(1, &ports).unwrap().is_done());
        let mut completion = task.finish().unwrap();
        graph.complete(&mut completion, &ports).unwrap();
    }
    while let Claim::Step(task) = graph.claim(&ports).unwrap() {
        complete(&graph, task, &ports);
    }
    let ready = graph.take_ready(&ports).unwrap().unwrap();
    let segments: Vec<_> = ready
        .assignments()
        .iter()
        .map(|pairs| (pairs.page().page, pairs.start(), pairs.length()))
        .collect();
    assert_eq!(
        segments,
        [
            (0, 0, 3000),
            (1, 0, 5000),
            (2, 0, 400),
            (3, 0, 8192),
            (3, 8192, 808),
            (4, 0, 0)
        ]
    );
}

#[test]
fn empty_runs_use_allowance_and_observe_a_stop() {
    const EMPTY_RUNS: usize = 513;
    let fixture = Fixture::new();
    let ports = fixture.work();
    let keys = sparse(1..3);
    let last: [&[Option<i64>]; 1] = [&keys];
    let mut runs: Vec<&[&[Option<i64>]]> = vec![&[]; EMPTY_RUNS];
    runs.push(&last);
    let begin = || {
        let input = fixture.capture(&runs, NullPolicy::Equal, IndexPurpose::KeyIds, None);
        BulkBuildGraph::begin(input, NonZeroUsize::new(2).unwrap(), &ports).unwrap()
    };

    let graph = begin();
    let mut skipped = 0;
    let task = loop {
        let mut step = StepWork::default();
        let claim = graph
            .claim_with_delivery(&ports, Default::default(), one_row_pages(), &mut step)
            .unwrap();
        assert_eq!(step.visits(), 1);
        match claim {
            None => skipped += 1,
            Some(Claim::Step(task)) => break task,
            Some(_) => panic!("the last run still has rows"),
        }
    };
    assert_eq!(skipped, EMPTY_RUNS);
    complete(&graph, task, &ports);

    // One check enters the claim, then one covers every 256 skipped runs.
    let graph = begin();
    let stop = StopAfter::new(2);
    let stopped = fixture.work_under(fixture.owner.as_ref(), &stop);
    let cause = error(graph.claim_with_delivery(
        &stopped,
        Default::default(),
        work_pages(8192),
        &mut StepWork::default(),
    ));
    assert_eq!(cause, KernelFailure::DeadlineExceeded.into());
    assert_eq!(graph.0.state().unwrap().pages.run, 256);
    assert_eq!(error(graph.take_ready(&ports)), cause);
}

#[test]
fn the_last_page_and_the_last_partition_hold_back_the_next_phase() {
    let fixture = Fixture::new();
    let ports = fixture.work();
    let graph = hash_graph(&fixture, &[200; 5], 3, &ports);
    for phase in [Phase::HashRoute, Phase::HashBuild] {
        let held = task(&graph, &ports);
        assert_eq!(held.phase(), phase);
        let mut held = finish(held, &ports);
        let mut others = 0;
        while let Claim::Step(task) = graph.claim(&ports).unwrap() {
            assert_eq!(task.phase(), phase);
            complete(&graph, task, &ports);
            others += 1;
        }
        // Every other task is done, and nothing is claimed a second time.
        assert!(matches!(graph.claim(&ports).unwrap(), Claim::Pending));
        assert!(graph.take_ready(&ports).unwrap().is_none());
        assert_eq!(graph.phase().unwrap(), phase);
        if phase == Phase::HashBuild {
            let partitions = graph.0.state().unwrap().hash().unwrap().partitions.len();
            assert_eq!(others + 1, partitions);
            assert!(partitions > 3, "more partitions than workers");
        } else {
            assert_eq!(others + 1, 5);
        }
        graph.complete(&mut held, &ports).unwrap();
    }
    assert!(graph.take_ready(&ports).unwrap().is_some());
}

#[test]
fn a_refused_delivery_installs_no_page_and_fails_the_graph() {
    use crate::runtime::query_memory::test_task_memory_context;
    use novarocks_execution_types::failure::FailureClass;
    use novarocks_memory::attribution::{ATTRIBUTION_THRESHOLD_BYTES, AttributingAllocator};
    use std::alloc::{GlobalAlloc, Layout, System};

    let fixture = Fixture::new();
    let ports = fixture.work();
    let graph = hash_graph(&fixture, &[80, 80], 2, &ports);
    let mut routed = finish(task(&graph, &ports), &ports);
    let scope = test_task_memory_context(ATTRIBUTION_THRESHOLD_BYTES as u64);
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(ATTRIBUTION_THRESHOLD_BYTES * 2, 8).unwrap();
    // SAFETY: the checked layout is retained through its matching deallocation.
    let backing = scope.run(|| unsafe { allocator.alloc(layout) }).unwrap();
    assert!(!backing.is_null());
    let result =
        graph.complete_with_publication(&mut routed, &ports, PublicationMemory::for_task(&scope));
    // SAFETY: the test still owns the original pointer and exact layout.
    unsafe { allocator.dealloc(backing, layout) };

    let cause = error(result);
    assert_eq!(cause.failure_fact().class(), FailureClass::Resource);
    assert_eq!(scope.query().accounted_bytes(), 0);
    assert!(
        graph
            .0
            .state()
            .unwrap()
            .hash()
            .unwrap()
            .routes
            .get(0)
            .is_err()
    );
    assert!(error(graph.claim(&ports)).same_occurrence(&cause));
    assert!(error(graph.take_ready(&ports)).same_occurrence(&cause));
}
