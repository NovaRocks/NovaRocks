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
    NullPolicy,
    bulk::CompleteInput,
    hash_layout::HashLayout,
    page_slots::PageSlots,
    route::{
        PageRoute,
        tests::{Control, Fixture, RefuseAfter, StopAfter},
    },
};
use super::*;
use crate::exec::pipeline::PressureTask;
use novarocks_functions::KernelFailure;
use std::collections::{BTreeMap, BTreeSet};

/// Whole pages, or segments of at most `segment` rows, in page order.
fn routes(
    input: &CompleteInput,
    bits: u32,
    segment: usize,
    work: &DirectWork<'_>,
) -> Arc<RouteDirectory> {
    let layout = HashLayout::for_bulk(bits, input.stats().exact().indexable_rows());
    let mut pages = Vec::new();
    for run in 0..input.runs().len() {
        let run = input.runs().run(run).unwrap();
        for page in 0..run.len() {
            let page = run.page(page).unwrap();
            let mut start = 0_usize;
            loop {
                let end = start.saturating_add(segment).min(page.len());
                pages.push(
                    PageRoute::new(
                        page.id(),
                        page.hashes(),
                        start..end,
                        layout,
                        work.owner,
                        work.control,
                    )
                    .unwrap(),
                );
                start = end;
                if end == page.len() {
                    break;
                }
            }
        }
    }
    let mut slots = PageSlots::new(work.owner);
    let first = slots.claim(pages.len(), work, Default::default()).unwrap();
    slots.install(first, pages).unwrap();
    Arc::new(RouteDirectory::new(layout, slots))
}

fn cursor(
    input: &CompleteInput,
    routes: &Arc<RouteDirectory>,
    partition: usize,
    input_keys: u64,
    work: &DirectWork<'_>,
) -> PartitionBuildCursor {
    let domain = input.stats().domain();
    PartitionBuildCursor::new(
        partition,
        Arc::clone(routes),
        input.runs().clone(),
        domain.spec(),
        domain.policy(),
        input.stats().purpose(),
        input_keys,
        work,
    )
    .unwrap()
}

fn finish(mut cursor: PartitionBuildCursor, limit: usize, work: &DirectWork<'_>) -> BuiltPartition {
    for _ in 0..1_000_000 {
        let mut step = StepWork::default();
        let advanced = cursor
            .advance(&mut step, limit, work, &mut GrowthGate::default())
            .unwrap();
        assert!(step.visits() <= limit);
        match advanced {
            StepAdvance::Done => return cursor.finish().unwrap(),
            StepAdvance::Progressed => assert_eq!(step.visits(), limit),
            StepAdvance::Waiting => panic!("nothing restricts this fixture"),
        }
    }
    panic!("the partition must finish");
}

/// Compares each row's key with every other row of the partition by the raw
/// values the test wrote, not by the hashes the build used.
fn assert_partition(
    built: &BuiltPartition,
    routes: &RouteDirectory,
    pages: &[(usize, &[Option<i64>])],
) -> usize {
    let ids = built.ids.as_ref().unwrap();
    let mut values = BTreeMap::new();
    let mut keys = BTreeSet::new();
    let mut rows = 0;
    assert_eq!(routes.len(), pages.len());
    for (ordinal, &(start, page_values)) in pages.iter().enumerate() {
        let route = routes.page(ordinal).unwrap();
        let source = route.partition(built.partition).unwrap();
        assert_eq!(route.start(), start);
        let ids = ids.page(ordinal, source.len());
        assert_eq!(ids.len(), source.len());
        for (&row, &id) in source.iter().zip(ids) {
            let value = page_values[route.start() + row as usize];
            assert_eq!(*values.entry(value).or_insert(id), id);
            keys.insert(id.index());
            rows += 1;
        }
    }
    assert_eq!(
        values.len(),
        keys.len(),
        "different keys have different ids"
    );
    assert_eq!(keys, (0..values.len()).collect());
    rows
}

#[test]
fn initial_capacity_is_an_even_share_of_the_input_estimate_capped_by_partition_rows() {
    assert_eq!(initial_keys(100, 5, 4), 2);
    assert_eq!(initial_keys(1, 5, 4), 1);
    assert_eq!(initial_keys(0, 5, 4), 0);
    assert_eq!(initial_keys(100, 0, 4), 0);
    assert_eq!(initial_keys(usize::MAX, u64::MAX, 1), usize::MAX);
}

#[test]
fn one_allowance_crosses_pages_and_keeps_the_original_row_of_every_key() {
    let fixture = Fixture::new();
    let work = fixture.work();
    let first = [7, 8, 7, 9].map(Some);
    let second = [8, 10, 7].map(Some);
    let input = fixture.capture(
        &[&[&first, &[], &second]],
        NullPolicy::Equal,
        IndexPurpose::KeyIds,
        None,
    );
    let routes = routes(&input, 0, usize::MAX, &work);
    let mut cursor = cursor(&input, &routes, 0, 4, &work);
    let advance = |cursor: &mut PartitionBuildCursor, limit| {
        cursor
            .advance(
                &mut StepWork::default(),
                limit,
                &work,
                &mut GrowthGate::default(),
            )
            .unwrap()
    };
    // Three directory entries and no row yet.
    assert_eq!(advance(&mut cursor, 3), StepAdvance::Progressed);
    assert_eq!((cursor.rows, cursor.page, cursor.offset), (7, 0, 0));
    // Four rows of the first page and one of the third.
    assert_eq!(advance(&mut cursor, 5), StepAdvance::Progressed);
    assert_eq!((cursor.page, cursor.offset), (2, 1));
    assert_eq!(advance(&mut cursor, 5), StepAdvance::Done);
    let built = cursor.finish().unwrap();
    let ids = built.ids.as_ref().unwrap();
    let id = |ids: &[KeyId]| ids.iter().map(|id| id.index()).collect::<Vec<_>>();
    assert_eq!(id(ids.page(0, 4)), [0, 1, 0, 2]);
    assert!(ids.page(1, 0).is_empty());
    assert_eq!(id(ids.page(2, 3)), [1, 3, 0]);
}

#[test]
fn partitions_give_every_row_one_exact_key_for_any_allowance_segment_and_collision() {
    let first: Vec<_> = (0..900)
        .map(|row| (row % 7 != 3).then_some(row % 211))
        .collect();
    let second: Vec<_> = (0..500).map(|row| Some(row * 3 - 400)).collect();
    for forced in [None, Some(0)] {
        for nulls in [NullPolicy::Equal, NullPolicy::Unmatchable] {
            for (limit, segment) in [(1, 300), (17, usize::MAX), (4096, 300)] {
                let fixture = Fixture::new();
                let work = fixture.work();
                let input = fixture.capture(
                    &[&[&first, &[]], &[], &[&second]],
                    nulls,
                    IndexPurpose::KeyIds,
                    forced,
                );
                let routes = routes(&input, 2, segment, &work);
                let mut sources: Vec<(usize, &[Option<i64>])> = Vec::new();
                for values in [&first[..], &[], &second[..]] {
                    let mut start = 0_usize;
                    loop {
                        sources.push((start, values));
                        start = start.saturating_add(segment).min(values.len());
                        if start == values.len() {
                            break;
                        }
                    }
                }
                assert_eq!(routes.len(), sources.len());
                let mut rows = 0;
                for partition in 0..routes.layout().partitions() {
                    // A low estimate makes the directory grow several times.
                    let built = finish(cursor(&input, &routes, partition, 4, &work), limit, &work);
                    assert_eq!(built.partition, partition);
                    rows += assert_partition(&built, &routes, &sources);
                }
                let excluded = match nulls {
                    NullPolicy::Equal => 0,
                    NullPolicy::Unmatchable => first.iter().filter(|value| value.is_none()).count(),
                };
                assert_eq!(rows, 1400 - excluded);
            }
        }
    }
}

#[test]
fn a_presence_partition_keeps_no_row_keys() {
    let fixture = Fixture::new();
    let work = fixture.work();
    let keys: Vec<_> = (0..300).map(|key| Some(key % 40)).collect();
    let input = fixture.capture(
        &[&[&keys]],
        NullPolicy::Unmatchable,
        IndexPurpose::PresenceOnly,
        None,
    );
    let routes = routes(&input, 1, usize::MAX, &work);
    for partition in 0..2 {
        let built = finish(cursor(&input, &routes, partition, 40, &work), 64, &work);
        assert!(built.ids.is_none());
    }
}

#[test]
fn an_empty_partition_hands_over_an_empty_index() {
    let fixture = Fixture::new();
    let work = fixture.work();
    let keys = [Some(5); 9];
    let input = fixture.capture(&[&[&keys]], NullPolicy::Equal, IndexPurpose::KeyIds, None);
    let routes = routes(&input, 2, usize::MAX, &work);
    let page = routes.page(0).unwrap();
    let mut empty = 0;
    for partition in 0..4 {
        let rows = page.partition(partition).unwrap().len();
        let built = finish(cursor(&input, &routes, partition, 1, &work), 8, &work);
        assert_eq!(built.ids.unwrap().ids.len(), rows);
        empty += usize::from(rows == 0);
    }
    assert_eq!(empty, 3);
}

// Both the initial reservation and a later insert park on the real Task pool.
// Each wait keeps the balance it posted, and a smaller allowance on resumption
// settles the rows that were already prepared.
#[test]
fn a_memory_wait_resumes_its_original_reservation_or_insert_once() {
    let pressure = PressureTask::new(64 << 20);
    let pool = pressure.task.query().pool();
    let original_capacity = pool.capacity_bytes();
    let mut background = pressure.task.growth();
    background
        .set_bytes(novarocks_memory::MemoryTrackingContext::TASK_GUARANTEE_BYTES as u64)
        .unwrap();
    let fixture = Fixture::new();
    let work = fixture.work();
    let keys: Vec<_> = (0..1000).map(Some).collect();
    let input = fixture.capture(&[&[&keys]], NullPolicy::Equal, IndexPurpose::KeyIds, None);
    let routes = routes(&input, 0, usize::MAX, &work);
    // Large enough for its reservation to be posted, and too low for the rows.
    let mut cursor = cursor(&input, &routes, 0, 250, &work);
    let advance = |cursor: &mut PartitionBuildCursor, limit: usize| {
        pressure.growth_step(|ctx| {
            ctx.with_growth(None, |step, gate| cursor.advance(step, limit, &work, gate))
                .unwrap()
        })
    };
    let (mut reservations, mut inserts) = (0, 0);
    let done = (0..1000).any(|_| {
        pool.publish_capacity_bytes(1);
        let (advanced, wait) = advance(&mut cursor, 100);
        if advanced != StepAdvance::Waiting {
            assert!(wait.is_none());
            return advanced == StepAdvance::Done;
        }
        assert!(wait.is_some());
        let posted = pool.outstanding_growth_bytes() - background.remaining_bytes();
        assert!(posted > 0);
        let (page, offset) = (cursor.page, cursor.offset);
        let prepared = cursor.pending.as_ref().map(|(_, end)| *end);
        let ids = cursor.ids.as_ref().unwrap().ids.len();
        assert_eq!(advance(&mut cursor, 100).0, StepAdvance::Waiting);
        assert_eq!((cursor.page, cursor.offset), (page, offset));
        assert_eq!(cursor.ids.as_ref().unwrap().ids.len(), ids);
        assert_eq!(
            pool.outstanding_growth_bytes() - background.remaining_bytes(),
            posted
        );
        pool.publish_capacity_bytes(original_capacity);
        pressure.pump.dispatch();
        let resumed = advance(&mut cursor, 1).0;
        match prepared {
            Some(end) => {
                inserts += 1;
                assert_eq!(cursor.ids.as_ref().unwrap().ids.len(), end);
            }
            None => {
                reservations += 1;
                assert!(matches!(cursor.stage, Stage::Insert));
            }
        }
        resumed == StepAdvance::Done
    });
    assert!(done);
    assert_eq!(reservations, 1);
    assert!(inserts > 1, "a low estimate grows more than once");
    pool.publish_capacity_bytes(original_capacity);
    let built = cursor.finish().unwrap();
    assert_eq!(assert_partition(&built, &routes, &[(0, &keys)]), 1000);
    assert_eq!(
        pool.outstanding_growth_bytes(),
        background.remaining_bytes()
    );
    drop(background);
    pressure.runtime.shutdown_driver_execution().unwrap();
}

#[test]
fn a_refusal_or_stop_keeps_its_cause_and_releases_the_partial_partition() {
    let fixture = Fixture::new();
    let keys: Vec<_> = (0..2000).map(Some).collect();
    let work = fixture.work();
    let input = fixture.capture(&[&[&keys]], NullPolicy::Equal, IndexPurpose::KeyIds, None);
    let routes = routes(&input, 0, usize::MAX, &work);
    // The cursor starts under the attempt's own ports, so that only its
    // advance meets the refusal or the stop.
    let run = |attempt: &Fixture, work: &DirectWork<'_>| {
        let mut cursor = cursor(&input, &routes, 0, 16, &attempt.work());
        loop {
            match cursor.advance(
                &mut StepWork::default(),
                128,
                work,
                &mut GrowthGate::default(),
            ) {
                Ok(StepAdvance::Done) => return None,
                Ok(_) => {}
                Err(cause) => {
                    assert!(cursor.finish().is_err());
                    return Some(cause);
                }
            }
        }
    };
    for admitted in [0, 1, 20] {
        let attempt = Fixture::new();
        let owner = RefuseAfter::new(attempt.owner.as_ref(), admitted);
        assert_eq!(
            run(&attempt, &attempt.work_under(&owner, &Control)),
            Some(RefuseAfter::cause())
        );
        assert!(attempt.leaves_nothing());
    }
    for checkpoints in [0, 5, 60] {
        let attempt = Fixture::new();
        let stop = StopAfter::new(checkpoints);
        assert_eq!(
            run(&attempt, &attempt.work_under(attempt.owner.as_ref(), &stop)),
            Some(KernelFailure::DeadlineExceeded.into())
        );
        assert!(attempt.leaves_nothing());
    }
    assert_eq!(run(&fixture, &fixture.work()), None);
}
