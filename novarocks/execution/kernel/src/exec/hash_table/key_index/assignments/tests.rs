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
    IndexPurpose, NullPolicy,
    bulk::CompleteInput,
    bulk_build::{BulkBuildGraph, Claim, Phase},
    route::tests::Fixture,
};
use super::*;
use std::{collections::HashMap, num::NonZeroUsize};

/// Builds with pages read in segments of `limit` rows, and returns every batch
/// of claimed tasks in reverse.
fn build(input: CompleteInput, limit: usize, work: &DirectWork<'_>) -> (Phase, BulkAssignments) {
    let graph = BulkBuildGraph::begin(input, NonZeroUsize::new(4).unwrap(), work).unwrap();
    let first = graph.phase().unwrap();
    loop {
        let mut tasks = Vec::new();
        while let Claim::Step(task) = graph.claim_rows(limit, work).unwrap() {
            tasks.push(task);
        }
        if tasks.is_empty() {
            let ready = graph.take_ready(work).unwrap().unwrap();
            return (first, ready.into_parts().1);
        }
        for mut task in tasks.into_iter().rev() {
            while !task.advance(limit, work).unwrap().is_done() {}
            let mut complete = task.finish().unwrap();
            graph.complete(&mut complete, work).unwrap();
        }
    }
}

/// Compares positions and keys with the values the test wrote.
fn assert_pairs(
    assignments: &BulkAssignments,
    pages: &[&[Option<i64>]],
    limit: usize,
    nulls: NullPolicy,
) {
    let mut segments = Vec::new();
    for values in pages {
        let mut start = 0;
        loop {
            let end = values.len().min(start + limit);
            segments.push((*values, start..end));
            start = end;
            if end == values.len() {
                break;
            }
        }
    }
    assert_eq!(assignments.range_count(), segments.len());
    assert!(assignments.range(segments.len()).is_err());
    let mut keys = HashMap::new();
    let mut values_of = HashMap::new();
    for (ordinal, (values, range)) in segments.into_iter().enumerate() {
        let page = assignments.range(ordinal).unwrap();
        assert_eq!((page.start(), page.length()), (range.start, range.len()));
        let all: Vec<_> = page.pairs(0).collect();
        assert_eq!(all.len(), page.len());
        let mut rows: Vec<_> = all.iter().map(|&(row, _)| row).collect();
        rows.sort_unstable();
        let participating: Vec<_> = range
            .filter(|&row| values[row].is_some() || nulls == NullPolicy::Equal)
            .collect();
        assert_eq!(rows, participating);
        for &(row, key) in &all {
            assert_eq!(*keys.entry(values[row]).or_insert(key), key);
            assert_eq!(*values_of.entry(key).or_insert(values[row]), values[row]);
        }
        // A reader may stop after any pair, and may read the page again.
        for from in 0..=all.len() {
            assert!(page.pairs(from).eq(all[from..].iter().copied()));
        }
    }
}

#[test]
fn every_pair_keeps_its_own_row_and_key_in_both_layouts() {
    for (spread, layout) in [(1, Phase::Init), (1_000_003_000, Phase::HashRoute)] {
        let page = |keys: &[i64]| -> Vec<Option<i64>> {
            keys.iter()
                .map(|&key| (key != 0).then_some(key * spread))
                .collect()
        };
        // Zero writes a NULL. Equal keys are interleaved with other keys.
        let interleaved = page(&[1, 2, 1, 4, 3, 5, 4, 1]);
        let gathered = page(&[1, 1, 1, 2, 3, 4, 4, 5]);
        let nullable = page(&[0, 4, 0, 1, 0, 0, 2]);
        let nulls_only = page(&[0; 5]);
        let pages: [&[Option<i64>]; 5] = [&interleaved, &[], &nullable, &nulls_only, &gathered];
        for nulls in [NullPolicy::Equal, NullPolicy::Unmatchable] {
            for limit in [1, 3, 8192] {
                let fixture = Fixture::new();
                let work = fixture.work();
                let input = fixture.capture(
                    &[&pages[..2], &[], &pages[2..]],
                    nulls,
                    IndexPurpose::KeyIds,
                    None,
                );
                let (first, assignments) = build(input, limit, &work);
                assert_eq!(first, layout);
                assert_pairs(&assignments, &pages, limit, nulls);
            }
        }
    }
}

#[test]
fn rows_of_a_large_page_keep_their_page_position_across_partitions() {
    let keys: Vec<_> = (0..2000)
        .map(|row| (row % 11 != 0).then_some((row % 137) * 1_000_003_000))
        .collect();
    let fixture = Fixture::new();
    let work = fixture.work();
    let input = fixture.capture(
        &[&[&keys]],
        NullPolicy::Unmatchable,
        IndexPurpose::KeyIds,
        None,
    );
    let (_, assignments) = build(input, 1024, &work);
    assert_eq!(assignments.range(1).unwrap().start(), 1024);
    assert_pairs(&assignments, &[&keys], 1024, NullPolicy::Unmatchable);
}
