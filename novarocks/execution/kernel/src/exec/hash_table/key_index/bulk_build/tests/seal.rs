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

//! The private graph's completion and Body-exit barriers govern publication.
//! Assertions use literal source rows and the original worker-local trackers.
use super::super::super::bulk_read::BulkKey;
use super::hash_tests::{bytes_input, drive};
use super::*;
use arrow::array::StringArray;

#[test]
fn sealed_hash_partitions_wait_for_the_last_build_completion() {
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
    // All keys route to partition zero. Hold its completion while all
    // remaining empty partitions exit. No reader may observe a partial view.
    let (_, _, held) = drive(&graph, &ports, Some(Phase::HashBuild));
    let held = held.unwrap_or_else(|| task(&graph, &ports));
    let mut complete = finish(held, &ports);
    for _ in 1..partitions.get() {
        let next = task(&graph, &ports);
        assert_eq!(next.phase(), Phase::HashBuild);
        let mut finished = finish(next, &ports);
        graph.complete(&mut finished, &ports).unwrap();
    }
    assert!(graph.take_ready(&ports).unwrap().is_none());
    assert_eq!(graph.phase().unwrap(), Phase::HashBuild);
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
fn hash_phases_never_publish_after_original_control_failure_or_lost_completion() {
    for phase in [
        Phase::HashRoute,
        Phase::HashInit,
        Phase::HashBuild,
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
