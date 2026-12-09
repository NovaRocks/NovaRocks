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

//! Common graph obligations not covered by low-level cursor tests: eager
//! merge progress, exact whole-route closure, independent physical occurrence
//! and value oracles, real worker turns and immutable publication boundaries.
use super::super::super::{bulk_read::BulkKey, local_hash::BYTE_HASH_INITS};
use super::*;
use arrow::array::StringArray;

type BytePages = Vec<(CapturedPageId, Vec<(usize, Option<String>)>)>;
fn byte_capture(
    nulls: NullPolicy,
    zero_hash: bool,
    pages: usize,
    page_rows: usize,
    all_null: bool,
    ports: &DirectWork<'_>,
) -> (BulkDomain, SealedCapture, BytePages) {
    let spec = KeySpec::new(
        &[FunctionValueType::new(DataType::Utf8, true)],
        &[nulls],
        ports.owner,
        &|| Ok(()),
    )
    .unwrap();
    let domain = if zero_hash {
        BulkDomain::new_forced_hash_for_test(&spec, ports.owner, ports.control, 0).unwrap()
    } else {
        BulkDomain::new(&spec, ports.owner, ports.control).unwrap()
    };
    let capture = CaptureWork {
        owner: ports.owner,
        allocator: ports.allocator.clone(),
        host: Arc::clone(&ports.host),
        control: ports.control,
    };
    let mut writer = domain.begin_capture(&capture).unwrap();
    let mut expected = Vec::new();
    for p in 0..pages {
        let values: Vec<Option<String>> = (0..page_rows)
            .map(|i| {
                if all_null || (p * page_rows + i).is_multiple_of(13) {
                    None
                } else {
                    Some(format!("key-{:02}-é中", (p * page_rows + i) % 67))
                }
            })
            .collect();
        let array: ArrayRef = Arc::new(StringArray::from(
            values.iter().map(Option::as_deref).collect::<Vec<_>>(),
        ));
        let readable = ReachableRows::all(array.len())
            .materialize_observed(
                &mut |layout| ports.owner.request(layout).map_err(ExecutionFailure::from),
                &mut |_| Ok(()),
            )
            .unwrap();
        let mut rows: Vec<usize> = (0..page_rows).rev().collect();
        if page_rows > 3 {
            rows.extend([3, 3, 0]);
        }
        let id = writer
            .push_evaluated(
                EvaluatedPage {
                    arrays: &[array],
                    bindings: &[FunctionValueType::new(DataType::Utf8, true)],
                    readable: &readable,
                    occurrences: &rows,
                },
                &mut ValueConversionContext::default(),
                &capture,
            )
            .unwrap();
        expected.push((
            id,
            rows.into_iter()
                .map(|row| (row, values[row].clone()))
                .collect(),
        ));
    }
    (domain, writer.seal(&capture).unwrap(), expected)
}

fn bytes_input(
    purpose: IndexPurpose,
    nulls: NullPolicy,
    zero_hash: bool,
    pages: usize,
    page_rows: usize,
    all_null: bool,
    ports: &DirectWork<'_>,
) -> (CompleteInput, BytePages) {
    let (domain, captured, expected) =
        byte_capture(nulls, zero_hash, pages, page_rows, all_null, ports);
    let capture = CaptureWork {
        owner: ports.owner,
        allocator: ports.allocator.clone(),
        host: Arc::clone(&ports.host),
        control: ports.control,
    };
    let complete = CompleteInput::from_captures(
        BulkInput::new(&domain, vec![captured], &capture).unwrap(),
        purpose,
        &capture,
    )
    .unwrap();
    (complete, expected)
}

#[expect(
    clippy::large_enum_variant,
    reason = "Exercises the original inline linear task/completion transition without a new carrier allocation."
)]
enum Step {
    Retained(BulkBuildStep),
    Complete(Completion),
}
/// At most two real workers advance at once. Retained route data may coexist
/// with merge leases, but do not create extra CPU positions or a second graph.
fn drive(
    graph: &BulkBuildGraph,
    ports: &DirectWork<'_>,
    stop: Option<Phase>,
) -> (
    Option<BulkReady>,
    BTreeMap<String, BTreeSet<usize>>,
    Option<BulkBuildStep>,
) {
    let mut pending = Vec::new();
    let mut workers = BTreeMap::<String, BTreeSet<usize>>::new();
    for _ in 0..20_000 {
        if pending.is_empty() && stop == Some(graph.phase().unwrap()) {
            return (None, workers, None);
        }
        while let Claim::Step(task) = graph.claim(ports).unwrap() {
            if stop == Some(task.phase()) {
                assert!(pending.is_empty());
                return (None, workers, Some(task));
            }
            pending.push(task);
        }
        if pending.is_empty() {
            let ready = graph
                .take_ready(ports)
                .unwrap()
                .expect("all selected work drained");
            return (Some(ready), workers, None);
        }
        assert!(graph.take_ready(ports).unwrap().is_none());
        let mut next = Vec::new();
        let mut inputs = pending.into_iter();
        loop {
            let group: Vec<BulkBuildStep> = inputs.by_ref().take(2).collect();
            if group.is_empty() {
                break;
            }
            let mut results = std::thread::scope(|scope| {
                let joins: Vec<_> =
                    group
                        .into_iter()
                        .enumerate()
                        .map(|(worker, mut task)| {
                            scope.spawn(move || {
                        let phase = task.phase();
                        let (owner, tracker) = fixture();
                        let ports = work(owner.as_ref(), &tracker, &Control);
                        let before = BYTE_HASH_INITS.with(|n| n.get());
                        let done = task.advance(17, &ports).unwrap().is_done();
                        assert_eq!(BYTE_HASH_INITS.with(|n| n.get()), before,
                            "captured bytes must never be rehashed by a build/assignment turn");
                        let result = if done { Step::Complete(task.finish().unwrap()) }
                            else { Step::Retained(task) };
                        (worker, phase, result)
                    })
                        })
                        .collect();
                joins
                    .into_iter()
                    .map(|j| j.join().unwrap())
                    .collect::<Vec<_>>()
            });
            results.reverse();
            for (worker, phase, step) in results {
                workers
                    .entry(format!("{phase:?}"))
                    .or_default()
                    .insert(worker);
                match step {
                    Step::Retained(task) => next.push(task),
                    Step::Complete(mut complete) => graph.complete(&mut complete, ports).unwrap(),
                }
            }
        }
        pending = next;
    }
    panic!("the dependency-aware test schedule must make progress");
}

#[test]
fn hash_preparation_pages_layout_workspaces_and_frontier_before_routes_can_claim() {
    let (owner, tracker) = fixture();
    let ports = work(owner.as_ref(), &tracker, &Control);
    let (domain, capture, expected) = byte_capture(NullPolicy::Equal, true, 2, 32, false, &ports);
    let workers = NonZeroUsize::new(4).unwrap();
    let live_slots = NonZeroUsize::new(2).unwrap();
    let mut preparation = BulkBuildPreparation::new(
        &domain,
        (vec![capture], ports.owner.storage_lifetime()),
        IndexPurpose::KeyIds,
        workers,
        live_slots,
        &ports,
    )
    .unwrap();
    let (graph, visits) = prepare_in_one_row_pages(&mut preparation, &ports, one_row_pages());
    assert_eq!(
        visits, 28,
        "three receipt operations, four partition entries, twelve workspace and slot entries, eight frontier entries, and one assignment header"
    );
    assert_eq!(graph.phase().unwrap(), Phase::HashRoute);
    let (ready, _, _) = drive(&graph, &ports, None);
    let assigned = ready
        .unwrap()
        .assignments()
        .map(|chunk| chunk.matches().len())
        .sum::<usize>();
    assert_eq!(
        assigned,
        expected.iter().map(|(_, rows)| rows.len()).sum::<usize>()
    );
}

#[test]
fn a_one_visit_route_reserves_then_advances_the_same_original_slot() {
    let (owner, tracker) = fixture();
    let ports = work(owner.as_ref(), &tracker, &Control);
    let (input, _) = bytes_input(
        IndexPurpose::KeyIds,
        NullPolicy::Equal,
        true,
        2,
        2,
        false,
        &ports,
    );
    let graph = BulkBuildGraph::begin(
        input,
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::MIN,
        &ports,
    )
    .unwrap();
    let mut first = task(&graph, &ports);
    let mut second = task(&graph, &ports);
    let route_state = |task: &BulkBuildStep| match &task.body {
        Some(Body::Hash(Some(hash::HashBody::Route {
            cursor,
            reserved_slot,
            ..
        }))) => (*reserved_slot, cursor.position()),
        _ => panic!("the original route body is still live"),
    };
    assert_eq!(route_state(&first), (None, 0));
    assert_eq!(first.advance(1, &ports).unwrap(), StepAdvance::Progressed);
    assert_eq!(route_state(&first), (Some(0), 0));
    assert_eq!(second.advance(1, &ports).unwrap(), StepAdvance::Progressed);
    assert_eq!(route_state(&second), (Some(1), 0));
    assert_eq!(first.advance(1, &ports).unwrap(), StepAdvance::Progressed);
    assert_eq!(route_state(&first), (None, 1));
    assert_eq!(route_state(&second), (Some(1), 0));
    assert_eq!(first.advance(1, &ports).unwrap(), StepAdvance::Progressed);
    assert_eq!(route_state(&first), (Some(0), 1));

    let stopped = graph.fail(KernelFailure::Cancelled.into());
    assert!(error(second.advance(1, &ports)).same_occurrence(&stopped));
    drop(first);
    drop(second);
    assert!(error(graph.take_ready(&ports)).same_occurrence(&stopped));
}

#[test]
fn hash_materialization_charges_each_skipped_partition_to_the_shared_page() {
    use novarocks_spi::connector::{ENGINE_OUTPUT_POLICY, ScanOutputPolicy};
    use std::num::NonZeroU32;

    let (owner, tracker) = fixture();
    let ports = work(owner.as_ref(), &tracker, &Control);
    let (input, expected) = bytes_input(
        IndexPurpose::KeyIds,
        NullPolicy::Equal,
        true,
        1,
        6,
        false,
        &ports,
    );
    let partitions = NonZeroUsize::new(8).unwrap();
    let graph = BulkBuildGraph::begin(input, partitions, NonZeroUsize::MIN, &ports).unwrap();
    let (_, _, materializing) = drive(&graph, &ports, Some(Phase::HashMaterialize));
    let materializing = materializing.unwrap_or_else(|| task(&graph, &ports));
    assert_eq!(materializing.phase(), Phase::HashMaterialize);
    let pages = WorkPages::new(ScanOutputPolicy {
        max_rows: NonZeroU32::MIN,
        ..ENGINE_OUTPUT_POLICY
    });
    let mut step = StepWork::default();
    assert_eq!(step.take(pages.rows(), 1), 1);
    assert!(
        graph
            .claim_with_delivery(&ports, None, pages, &mut step)
            .unwrap()
            .is_none()
    );

    // Hash zero puts one original chunk in partition zero. Its boundary and
    // the following seven empty partitions each take a whole one-row step.
    for _ in 0..partitions.get() {
        let mut step = StepWork::default();
        assert!(
            graph
                .claim_with_delivery(&ports, None, pages, &mut step)
                .unwrap()
                .is_none()
        );
        assert_eq!(step.visits(), 1);
        assert_eq!(graph.phase().unwrap(), Phase::HashMaterialize);
    }
    let mut step = StepWork::default();
    assert!(matches!(
        graph
            .claim_with_delivery(&ports, None, pages, &mut step)
            .unwrap(),
        Some(Claim::Pending)
    ));
    assert_eq!(step.visits(), 0);
    assert!(graph.take_ready(&ports).unwrap().is_none());

    let mut complete = finish(materializing, &ports);
    graph.complete(&mut complete, &ports).unwrap();
    let (ready, _, _) = drive(&graph, &ports, None);
    let ready = ready.unwrap();
    let occurrences = ready
        .assignments()
        .map(|assignment| assignment.matches().len())
        .sum::<usize>();
    assert_eq!(
        occurrences,
        expected.iter().map(|(_, rows)| rows.len()).sum::<usize>()
    );
}

#[test]
fn hash_graph_parallel_tasks_close_all_physical_rows_and_compact_fragmented_representatives() {
    for zero_hash in [false, true] {
        let (owner, tracker) = fixture();
        let ports = work(owner.as_ref(), &tracker, &Control);
        let (input, expected) = bytes_input(
            IndexPurpose::KeyIds,
            NullPolicy::Equal,
            zero_hash,
            80,
            72,
            false,
            &ports,
        );
        let source_array = Arc::downgrade(
            &input
                .runs()
                .run(0)
                .unwrap()
                .page(0)
                .unwrap()
                .input()
                .arrays()[0],
        );
        let graph = BulkBuildGraph::begin(
            input,
            NonZeroUsize::new(2).unwrap(),
            NonZeroUsize::new(1).unwrap(),
            &ports,
        )
        .unwrap();
        assert_eq!(graph.phase().unwrap(), Phase::HashRoute);
        let (ready, workers, _) = drive(&graph, &ports, None);
        let ready = ready.unwrap();
        for phase in [
            Phase::HashRoute,
            Phase::HashInit,
            Phase::HashBuild,
            Phase::Assign,
        ] {
            assert_eq!(workers[&format!("{phase:?}")].len(), 2, "{phase:?}");
        }
        let mut seen = BTreeSet::new();
        let mut by_value = BTreeMap::<Option<String>, BulkKey>::new();
        let mut by_id = std::collections::HashMap::<BulkKey, Option<String>>::new();
        for chunk in ready.assignments() {
            let (_, rows) = expected.iter().find(|(id, _)| *id == chunk.page()).unwrap();
            for (i, found) in chunk.matches().iter().enumerate() {
                let occurrence = chunk.start() + i;
                assert!(seen.insert((chunk.page().run.index(), chunk.page().page, occurrence)));
                assert_eq!(chunk.row(i).unwrap(), rows[occurrence].0);
                let value = rows[occurrence].1.clone();
                let BulkMatch::Found(key) = found else {
                    panic!("null-safe inputs all participate")
                };
                if zero_hash {
                    assert_eq!(key.partition, 0);
                }
                if let Some(old) = by_value.insert(value.clone(), *key) {
                    assert_eq!(old, *key);
                }
                if let Some(old) = by_id.insert(*key, value.clone()) {
                    assert_eq!(old, value);
                }
            }
        }
        assert_eq!(
            seen.len(),
            expected.iter().map(|(_, r)| r.len()).sum::<usize>()
        );
        assert_eq!(by_value.len(), 68);
        let keys: Vec<_> = by_value.values().copied().collect();
        let read = ready.read_keys(&keys, owner.as_ref(), &Control).unwrap();
        assert!(
            read.columns()[0].pages().len() <= 2,
            "80 tiny source pages must become class-sized representative pages"
        );
        drop(read);
        let result = ready
            .export_keys(
                &keys,
                &[FunctionValueType::new(DataType::Utf8, true)],
                owner.as_ref(),
                expression_allocation_host(tracker.clone()),
                &Control,
            )
            .unwrap();
        let values = result.arrays()[0]
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for (i, expected) in by_value.keys().enumerate() {
            assert_eq!(values.iter().nth(i).unwrap(), expected.as_deref());
        }
        drop(result);
        let (index, assignments) = ready.into_parts();
        assert_eq!(
            assignments
                .iter()
                .map(|chunk| chunk.matches().len())
                .sum::<usize>(),
            seen.len()
        );
        drop(graph);
        assert!(
            source_array.upgrade().is_some(),
            "real assignment source custody remains"
        );
        drop(assignments);
        assert!(
            source_array.upgrade().is_none(),
            "consumed assignment no longer pins original input pages"
        );
        // Independent query custody remains usable after actual input exit.
        let result = index
            .export_keys(
                &keys,
                &[FunctionValueType::new(DataType::Utf8, true)],
                owner.as_ref(),
                expression_allocation_host(tracker.clone()),
                &Control,
            )
            .unwrap();
        let values = result.arrays()[0]
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            values.iter().collect::<Vec<_>>(),
            by_value.keys().map(Option::as_deref).collect::<Vec<_>>()
        );
        drop(result);
        drop(index);
        drop(ports);
        drop(owner);
        assert_eq!(tracker.current(), 0);
    }
}

#[test]
fn queued_merge_after_enumeration_eof_is_pending_work_not_a_broken_barrier() {
    let (owner, tracker) = fixture();
    let ports = work(owner.as_ref(), &tracker, &Control);
    let (input, _) = bytes_input(
        IndexPurpose::KeyIds,
        NullPolicy::Equal,
        true,
        2,
        80,
        false,
        &ports,
    );
    let graph = BulkBuildGraph::begin(
        input,
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        &ports,
    )
    .unwrap();
    let mut first = task(&graph, &ports);
    let mut second = task(&graph, &ports);
    assert!(!first.advance(256, &ports).unwrap().is_done());
    assert!(!second.advance(256, &ports).unwrap().is_done());
    // Both final partials are queued for p0. Keep its first merge busy while
    // final route cursors exit and enumeration discovers the actual EOF.
    let merge = task(&graph, &ports);
    assert!(matches!(
        merge.body.as_ref(),
        Some(Body::Hash(Some(hash::HashBody::Merge { .. })))
    ));
    for mut route in [first, second] {
        assert!(route.advance(256, &ports).unwrap().is_done());
        let mut complete = route.finish().unwrap();
        graph.complete(&mut complete, &ports).unwrap();
    }
    assert!(matches!(graph.claim(&ports).unwrap(), Claim::Pending));
    assert!(graph.0.state().unwrap().exhausted);
    let mut complete = finish(merge, &ports);
    graph.complete(&mut complete, &ports).unwrap();
    assert_eq!(graph.phase().unwrap(), Phase::HashRoute);
    assert!(graph.take_ready(&ports).unwrap().is_none());
    let remaining = task(&graph, &ports);
    assert!(matches!(
        remaining.body.as_ref(),
        Some(Body::Hash(Some(hash::HashBody::Merge { .. })))
    ));
    let mut complete = finish(remaining, &ports);
    graph.complete(&mut complete, &ports).unwrap();
    assert_eq!(graph.phase().unwrap(), Phase::HashInit);
    assert!(drive(&graph, &ports, None).0.is_some());
}

#[test]
fn full_frontier_stops_route_data_without_stopping_eager_merge_progress() {
    let (owner, tracker) = fixture();
    let ports = work(owner.as_ref(), &tracker, &Control);
    let (input, _) = bytes_input(
        IndexPurpose::KeyIds,
        NullPolicy::Equal,
        true,
        128,
        80,
        false,
        &ports,
    );
    let graph = BulkBuildGraph::begin(
        input,
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        &ports,
    )
    .unwrap();
    let mut routes = [task(&graph, &ports), task(&graph, &ports)];
    for route in &mut routes {
        assert_eq!(route.advance(256, &ports).unwrap(), StepAdvance::Progressed);
    }
    assert_eq!(
        graph
            .0
            .state()
            .unwrap()
            .hash
            .as_ref()
            .unwrap()
            .frontier_counts(),
        (0, 2, 0)
    );
    for _ in 0..5 {
        for route in &mut routes {
            assert_eq!(route.advance(256, &ports).unwrap(), StepAdvance::Blocked);
        }
    }
    assert_eq!(
        graph
            .0
            .state()
            .unwrap()
            .hash
            .as_ref()
            .unwrap()
            .frontier_counts(),
        (0, 2, 0)
    );
    let merge = task(&graph, &ports);
    assert_eq!(
        graph
            .0
            .state()
            .unwrap()
            .hash
            .as_ref()
            .unwrap()
            .frontier_counts(),
        (0, 1, 1)
    );
    let mut complete = finish(merge, &ports);
    graph.complete(&mut complete, &ports).unwrap();
    assert_eq!(
        graph
            .0
            .state()
            .unwrap()
            .hash
            .as_ref()
            .unwrap()
            .frontier_counts(),
        (1, 1, 0)
    );
    for mut route in routes {
        assert!(route.advance(256, &ports).unwrap().is_done());
        let mut complete = route.finish().unwrap();
        graph.complete(&mut complete, &ports).unwrap();
    }
    // Both original cursors have exited, so a workspace is available. Hold
    // p0's next merge while another cursor fills the last frontier position.
    let held_merge = task(&graph, &ports);
    assert!(matches!(
        held_merge.body.as_ref(),
        Some(Body::Hash(Some(hash::HashBody::Merge { .. })))
    ));
    let mut next_route = task(&graph, &ports);
    assert!(!next_route.advance(256, &ports).unwrap().is_done());
    assert_eq!(
        graph
            .0
            .state()
            .unwrap()
            .hash
            .as_ref()
            .unwrap()
            .frontier_counts(),
        (0, 1, 1)
    );
    // No new range may be claimed while queued+merging fill the frontier,
    // even though the other original workspace is now free.
    assert!(matches!(graph.claim(&ports).unwrap(), Claim::Pending));
    let mut complete = finish(held_merge, &ports);
    graph.complete(&mut complete, &ports).unwrap();
    assert!(next_route.advance(256, &ports).unwrap().is_done());
    let mut complete = next_route.finish().unwrap();
    graph.complete(&mut complete, &ports).unwrap();
    assert!(drive(&graph, &ports, None).0.is_some());
}

#[test]
fn refused_merge_delivery_never_reopens_the_committed_frontier_slot() {
    use novarocks_execution_contract::failure::{FailureClass, FailureProjection};
    use novarocks_memory::attribution::{ATTRIBUTION_THRESHOLD_BYTES, AttributingAllocator};
    use novarocks_memory::{AuthorityConfig, CapacityError, ExternalRef, MemoryAuthority};
    use std::{
        alloc::{GlobalAlloc, Layout, System},
        num::NonZeroU64,
    };

    let (owner, tracker) = fixture();
    let ports = work(owner.as_ref(), &tracker, &Control);
    let (input, _) = bytes_input(
        IndexPurpose::KeyIds,
        NullPolicy::Equal,
        true,
        2,
        80,
        false,
        &ports,
    );
    let graph = BulkBuildGraph::begin(
        input,
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        &ports,
    )
    .unwrap();
    let mut routes = [task(&graph, &ports), task(&graph, &ports)];
    for route in &mut routes {
        assert_eq!(route.advance(256, &ports).unwrap(), StepAdvance::Progressed);
    }
    let mut merge = task(&graph, &ports);
    assert!(matches!(graph.claim(&ports).unwrap(), Claim::Pending));

    let mut config = AuthorityConfig::new(128 * 1024, 64 * 1024, 64 * 1024);
    config.max_accounts = 32;
    config.metadata_budget_bytes = 16 * 1024;
    config.max_active_owners = 4;
    let authority = MemoryAuthority::new(config).unwrap();
    let limit = ATTRIBUTION_THRESHOLD_BYTES as u64;
    let account = authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(limit).unwrap())
        .unwrap();
    let advanced = merge.advance(1, &ports).unwrap();
    assert_eq!(advanced, StepAdvance::Done);
    assert!(matches!(graph.claim(&ports).unwrap(), Claim::Pending));

    // Keep sibling ordinary backing live across this first shared handoff.
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(ATTRIBUTION_THRESHOLD_BYTES * 2, 8).unwrap();
    let backing = account
        .run_work_scope(|| {
            // SAFETY: the checked layout is retained through its matching deallocation.
            unsafe { allocator.alloc(layout) }
        })
        .unwrap();
    assert!(!backing.is_null());
    let mut completion = merge.finish().unwrap();
    let result = graph.complete_with_work(&mut completion, &ports, Some(&account));
    // SAFETY: the test still owns the original pointer and exact layout.
    unsafe { allocator.dealloc(backing, layout) };

    let cause = error(result);
    assert_eq!(cause.failure_fact().class(), FailureClass::Resource);
    assert!(
        matches!(account.work_terminal_failure(), Some(CapacityError::QueryLimit(refusal))
        if refusal.limit == limit && refusal.committed > limit)
    );
    assert_eq!(account.work_committed_bytes(), Some(0));
    assert!(error(graph.claim(&ports)).same_occurrence(&cause));
    assert_eq!(
        graph
            .0
            .state()
            .unwrap()
            .hash
            .as_ref()
            .unwrap()
            .frontier_counts(),
        (0, 1, 1)
    );
}

#[test]
fn exact_empty_build_keeps_all_null_unmatchable_occurrences_and_presence_has_no_assignment() {
    for (pages, page_rows) in [(3, 37), (0, 0), (1, 0)] {
        for purpose in [IndexPurpose::KeyIds, IndexPurpose::PresenceOnly] {
            let (owner, tracker) = fixture();
            let ports = work(owner.as_ref(), &tracker, &Control);
            let (input, expected) = bytes_input(
                purpose,
                NullPolicy::Unmatchable,
                false,
                pages,
                page_rows,
                true,
                &ports,
            );
            let graph = BulkBuildGraph::begin(
                input,
                NonZeroUsize::new(2).unwrap(),
                NonZeroUsize::new(1).unwrap(),
                &ports,
            )
            .unwrap();
            assert_eq!(
                graph.phase().unwrap(),
                if purpose == IndexPurpose::KeyIds {
                    Phase::Assign
                } else {
                    Phase::Ready
                }
            );
            let ready = drive(&graph, &ports, None).0.unwrap();
            if purpose == IndexPurpose::KeyIds {
                let mut seen = BTreeSet::new();
                for chunk in ready.assignments() {
                    let (_, rows) = expected.iter().find(|(id, _)| *id == chunk.page()).unwrap();
                    for (i, found) in chunk.matches().iter().enumerate() {
                        assert_eq!(*found, BulkMatch::Unmatchable);
                        assert_eq!(chunk.row(i).unwrap(), rows[chunk.start() + i].0);
                        assert!(seen.insert((chunk.page().page, chunk.start() + i)));
                    }
                }
                assert_eq!(
                    seen.len(),
                    expected.iter().map(|(_, rows)| rows.len()).sum::<usize>()
                );
            } else {
                assert_eq!(ready.assignments().count(), 0);
            }
        }
    }
}

#[test]
fn hash_presence_retains_exact_membership_without_public_ids_or_occurrence_assignments() {
    let (owner, tracker) = fixture();
    let ports = work(owner.as_ref(), &tracker, &Control);
    let (input, _) = bytes_input(
        IndexPurpose::PresenceOnly,
        NullPolicy::Unmatchable,
        false,
        8,
        80,
        false,
        &ports,
    );
    let runs = input.runs().clone();
    let graph = BulkBuildGraph::begin(
        input,
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        &ports,
    )
    .unwrap();
    let ready = drive(&graph, &ports, None).0.unwrap();
    assert_eq!(ready.assignments().count(), 0);
    for run in 0..runs.len() {
        for p in 0..runs.run(run).unwrap().len() {
            let page = runs.run(run).unwrap().page(p).unwrap();
            let prepared = PreparedKeyBatch::from_captured(
                ready.view().spec(),
                page.input(),
                ports.allocator.clone(),
                &|| Ok(()),
            )
            .unwrap();
            let contains = ready
                .view()
                .contains(&prepared, Some(page.hashes()), owner.as_ref(), &Control)
                .unwrap();
            assert_eq!(contains.present(), contains.participates());
            assert!(
                ready
                    .view()
                    .probe_range(
                        &prepared,
                        Some(page.hashes()),
                        0..0,
                        owner.as_ref(),
                        &Control
                    )
                    .is_err()
            );
        }
    }
    assert!(ready.read_keys(&[], owner.as_ref(), &Control).is_err());
}

#[test]
fn hash_phases_never_publish_after_original_control_failure_or_lost_completion() {
    for phase in [
        Phase::HashRoute,
        Phase::HashInit,
        Phase::HashBuild,
        Phase::HashMaterialize,
        Phase::HashPublish,
        Phase::HashRetire,
        Phase::Assign,
    ] {
        for after_work in [false, true] {
            let (owner, tracker) = fixture();
            let ports = work(owner.as_ref(), &tracker, &Control);
            let (input, _) = bytes_input(
                IndexPurpose::KeyIds,
                NullPolicy::Equal,
                true,
                2,
                20,
                false,
                &ports,
            );
            let graph = BulkBuildGraph::begin(
                input,
                NonZeroUsize::new(2).unwrap(),
                NonZeroUsize::new(2).unwrap(),
                &ports,
            )
            .unwrap();
            let (ready, _, held) = drive(&graph, &ports, Some(phase));
            assert!(ready.is_none(), "{phase:?}");
            let mut original = held.unwrap_or_else(|| task(&graph, &ports));
            let stop = Stopped(AtomicBool::new(true));
            let stopped = work(owner.as_ref(), &tracker, &stop);
            let cause = if after_work {
                // Run a real finite turn, then refuse completion. A completed
                // cursor still cannot substitute for the common phase barrier.
                let mut done = finish(original, &ports);
                error(graph.complete(&mut done, &stopped))
            } else {
                error(original.advance(1, &stopped))
            };
            assert_eq!(error(graph.take_ready(&ports)), cause, "{phase:?}");
        }
        let (owner, tracker) = fixture();
        let ports = work(owner.as_ref(), &tracker, &Control);
        let (input, _) = bytes_input(
            IndexPurpose::KeyIds,
            NullPolicy::Equal,
            true,
            2,
            20,
            false,
            &ports,
        );
        let graph = BulkBuildGraph::begin(
            input,
            NonZeroUsize::new(2).unwrap(),
            NonZeroUsize::new(2).unwrap(),
            &ports,
        )
        .unwrap();
        let (ready, _, held) = drive(&graph, &ports, Some(phase));
        assert!(ready.is_none(), "{phase:?}");
        drop(held.unwrap_or_else(|| task(&graph, &ports)));
        assert!(graph.take_ready(&ports).is_err());
    }
}
