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

//! Obligations of the hash phases: whole-route closure, independent physical
//! occurrence and value oracles, real worker turns and publication boundaries.
use super::super::super::local_hash::BYTE_HASH_INITS;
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

pub(super) fn bytes_input(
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
/// At most two real workers advance at once.
pub(super) fn drive(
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
fn hash_preparation_pages_reach_routing_without_losing_a_row() {
    let (owner, tracker) = fixture();
    let ports = work(owner.as_ref(), &tracker, &Control);
    let (domain, capture, expected) = byte_capture(NullPolicy::Equal, true, 2, 32, false, &ports);
    let workers = NonZeroUsize::new(4).unwrap();
    let mut preparation = BulkBuildPreparation::new(
        &domain,
        (vec![capture], ports.owner.storage_lifetime()),
        IndexPurpose::KeyIds,
        workers,
        &ports,
    )
    .unwrap();
    let graph = prepare_in_one_row_pages(&mut preparation, &ports, one_row_pages());
    assert_eq!(graph.phase().unwrap(), Phase::HashRoute);
    let (ready, _, _) = drive(&graph, &ports, None);
    let assigned = ready
        .unwrap()
        .assignments()
        .iter()
        .map(|pairs| pairs.len())
        .sum::<usize>();
    assert_eq!(
        assigned,
        expected.iter().map(|(_, rows)| rows.len()).sum::<usize>()
    );
}

#[test]
fn an_input_without_a_participating_row_is_ready_without_reading_a_page() {
    for (pages, page_rows) in [(3, 37), (0, 0), (1, 0)] {
        for purpose in [IndexPurpose::KeyIds, IndexPurpose::PresenceOnly] {
            let (owner, tracker) = fixture();
            let ports = work(owner.as_ref(), &tracker, &Control);
            let (input, _) = bytes_input(
                purpose,
                NullPolicy::Unmatchable,
                false,
                pages,
                page_rows,
                true,
                &ports,
            );
            let graph =
                BulkBuildGraph::begin(input, NonZeroUsize::new(2).unwrap(), &ports).unwrap();
            assert_eq!(graph.phase().unwrap(), Phase::Ready);
            assert!(matches!(graph.claim(&ports).unwrap(), Claim::Finished));
            let ready = graph.take_ready(&ports).unwrap().unwrap();
            assert_eq!(ready.assignments().range_count(), 0);
            assert!(ready.assignments().range(0).is_err());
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
    let graph = BulkBuildGraph::begin(input, NonZeroUsize::new(2).unwrap(), &ports).unwrap();
    let ready = drive(&graph, &ports, None).0.unwrap();
    assert_eq!(ready.assignments().range_count(), 0);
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
