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

//! Observe private heap storage, group ownership, batch rewrites and parked
//! growth. Compare output to a stable full permutation of the fixture rows.
use super::*;
use crate::exec::chunk::typed_fixture;
use crate::exec::operators::aggregate_fixture::runtime_construction_factory;
use crate::runtime::{layout_probe::LayoutProbe, runtime_state::RuntimeErrorState};
use arrow::{
    array::{Array, Int32Array, StringViewArray, StringViewBuilder, StructArray},
    buffer::{Buffer, NullBuffer},
    datatypes::{DataType, Field},
    record_batch::RecordBatch,
};
use novarocks_local_program::SlotId;
use novarocks_scalar_types::FunctionValueType;

#[derive(Default)]
pub(super) struct Observations {
    initial: usize,
    visits: usize,
    rewrites: usize,
    other: usize,
}
impl Observations {
    pub(super) fn visit(&mut self, id: u64, count: usize) {
        if id == 0 {
            self.visits += count;
        }
    }
    pub(super) fn replace(&mut self, id: u64, count: usize) {
        if id != 0 {
            self.other += count;
        } else if self.initial == 0 {
            self.initial = count;
        } else {
            self.rewrites += count;
        }
    }
}

fn control() -> RuntimeKernelControl {
    let error = Arc::new(RuntimeErrorState::default());
    let mut control = RuntimeKernelControl::new(error.clone());
    control.bind_construction_factory(runtime_construction_factory(
        LayoutProbe::new("incremental sort retention"),
        error,
    ));
    control
}

fn ids(values: Vec<i32>) -> Arc<Chunk> {
    let rows = values.len();
    Arc::new(typed_fixture::columns(
        &["id"],
        &[SlotId::new(1)],
        &[FunctionValueType::new(DataType::Int32, false)],
        vec![Arc::new(Int32Array::from(values))],
        rows,
    ))
}

fn value(address: &Address) -> i32 {
    address.source.columns()[0]
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap()
        .value(address.row)
}

fn offer(
    candidates: &mut Candidates,
    source: &Arc<Chunk>,
    row: usize,
    key: &mut Encoded,
    limit: usize,
) -> usize {
    let mut yields = 0;
    loop {
        let mut work = StepWork::default();
        if candidates
            .insert(
                source,
                row,
                key,
                &mut work,
                limit,
                &mut GrowthGate::default(),
            )
            .unwrap()
        {
            return yields;
        }
        assert_eq!(work.visits(), limit);
        yields += 1;
    }
}

fn finish(
    candidates: &mut Candidates,
    source: &Arc<Chunk>,
    control: &RuntimeKernelControl,
    limit: usize,
) {
    let schema = source.chunk_schema_ref();
    let creation = SortCreation::new(control.construction_factory().unwrap(), &schema);
    loop {
        let mut work = StepWork::default();
        if candidates
            .finish_batch(
                source,
                &creation,
                control,
                &mut work,
                limit,
                &mut GrowthGate::default(),
            )
            .unwrap()
        {
            return;
        }
        assert_eq!(work.visits(), limit);
    }
}

fn read(candidates: &mut Candidates) -> Option<Address> {
    loop {
        let mut work = StepWork::default();
        if let Some(address) = candidates.next(&mut work, 1) {
            return address;
        }
        assert_eq!(work.visits(), 1);
    }
}

fn reference(input: &[(u8, u8)], rank: PartitionRank, keep: usize) -> Vec<i32> {
    let mut order: Vec<_> = (0..input.len()).collect();
    order.sort_by_key(|&i| input[i]);
    let mut expected = vec![];
    let mut previous = None;
    let (mut rows, mut first, mut groups) = (0, 0, 0);
    for i in order {
        let (p, o) = input[i];
        if previous.is_none_or(|(partition, _)| partition != p) {
            rows = 0;
            groups = 0;
        }
        if previous != Some((p, o)) {
            first = rows;
            groups += 1;
        }
        previous = Some((p, o));
        rows += 1;
        let include = match rank {
            PartitionRank::RowNumber => rows <= keep,
            PartitionRank::Rank => first < keep,
            PartitionRank::DenseRank => groups <= keep,
        };
        if include {
            expected.push(i as i32);
        }
    }
    expected
}

#[test]
fn stable_boundaries_match_every_prefix_with_and_without_order_keys() {
    let control = control();
    let interleaved = [
        (2, 3),
        (1, 1),
        (2, 3),
        (2, 2),
        (1, 2),
        (2, 1),
        (2, 2),
        (1, 1),
        (2, 1),
        (1, 0),
    ];
    for tuples in [interleaved, interleaved.map(|(p, _)| (p, 0))] {
        for rank in [
            PartitionRank::RowNumber,
            PartitionRank::Rank,
            PartitionRank::DenseRank,
        ] {
            for keep in [0, 2, usize::MAX] {
                for end in 1..=tuples.len() {
                    let mut candidates = Candidates::new(rank, keep);
                    for start in (0..end).step_by(3) {
                        let stop = end.min(start + 3);
                        let source = ids((start as i32..stop as i32).collect());
                        for (row, &(p, o)) in tuples[start..stop].iter().enumerate() {
                            let mut key = Encoded {
                                partition: vec![p],
                                order: if o == 0 { vec![] } else { vec![o] },
                            };
                            offer(&mut candidates, &source, row, &mut key, 1);
                        }
                        finish(&mut candidates, &source, &control, 1);
                    }
                    let actual = std::iter::from_fn(|| read(&mut candidates))
                        .map(|a| value(&a))
                        .collect::<Vec<_>>();
                    assert_eq!(
                        actual,
                        reference(&tuples[..end], rank, keep),
                        "{rank:?} {keep} {end}"
                    );
                    assert!(candidates.batches.is_empty() && candidates.partitions.is_empty());
                    assert!(candidates.changed.is_empty());
                }
            }
        }
    }
}

#[test]
fn sorting_resumes_in_the_same_heap_and_each_address_owns_the_payload() {
    let source = ids(vec![4, 1, 2, 1, 3]);
    let old = Arc::downgrade(&source);
    let mut candidates = Candidates::new(PartitionRank::RowNumber, usize::MAX);
    for (row, id) in [4, 1, 2, 1, 3].into_iter().enumerate() {
        offer(&mut candidates, &source, row, &mut id_key(id), 1);
    }
    finish(&mut candidates, &source, &control(), 1);
    drop(source);
    let heap = match candidates.partitions.first_key_value().unwrap().1 {
        Partition::Heap(entries) => entries.as_ptr(),
        _ => panic!("expected an open heap"),
    };
    assert!(candidates.next(&mut StepWork::default(), 1).is_none());
    let Partition::Sorting { entries, unsorted } =
        candidates.partitions.first_key_value().unwrap().1
    else {
        panic!("expected an unfinished sort")
    };
    assert_eq!(entries.as_ptr(), heap);
    assert!(*unsorted < entries.len() && *unsorted > 1);
    let mut output = std::iter::from_fn(|| read(&mut candidates)).collect::<Vec<_>>();
    assert_eq!(
        output.iter().map(|a| a.row).collect::<Vec<_>>(),
        [1, 3, 2, 4, 0]
    );
    assert!(candidates.batches.is_empty());
    output.truncate(1);
    assert!(old.upgrade().is_some());
    drop(output);
    assert!(old.upgrade().is_none());
}

#[test]
fn whole_peer_queue_detaches_before_incremental_release() {
    let source = ids((0..129).collect());
    let control = control();
    for rank in [PartitionRank::Rank, PartitionRank::DenseRank] {
        let mut candidates = Candidates::new(rank, 1);
        for row in 0..128 {
            offer(
                &mut candidates,
                &source,
                row,
                &mut Encoded {
                    partition: vec![],
                    order: vec![2],
                },
                1,
            );
        }
        let mut key = Encoded {
            partition: vec![],
            order: vec![1],
        };
        assert!(
            !candidates
                .insert(
                    &source,
                    128,
                    &mut key,
                    &mut StepWork::default(),
                    1,
                    &mut GrowthGate::default()
                )
                .unwrap()
        );
        assert_eq!(candidates.retiring.len(), 128);
        let Partition::Peers { groups, rows } = &candidates.partitions[&vec![]] else {
            panic!("peer groups")
        };
        assert_eq!(*rows, 1);
        assert_eq!(groups.keys().collect::<Vec<_>>(), [&vec![1]]);
        assert!(offer(&mut candidates, &source, 128, &mut key, 3) > 1);
        finish(&mut candidates, &source, &control, 1);
        assert_eq!(value(&read(&mut candidates).unwrap()), 128);
        assert!(read(&mut candidates).is_none());
    }
}

fn capacities(candidates: &Candidates) -> (usize, usize) {
    let p = candidates.partitions.keys().map(Vec::capacity).sum();
    let o = candidates
        .partitions
        .values()
        .map(|partition| match partition {
            Partition::Heap(entries) => entries.iter().map(|e| e.order.capacity()).sum::<usize>(),
            Partition::Peers { groups, .. } => groups.keys().map(Vec::capacity).sum(),
            _ => panic!("expected open input"),
        })
        .sum();
    (p, o)
}

#[test]
fn wide_keys_reuse_only_live_or_scratch_capacity_across_replacements() {
    let control = control();
    for (rank, partitions) in [
        (PartitionRank::RowNumber, 1),
        (PartitionRank::RowNumber, 2),
        (PartitionRank::Rank, 2),
        (PartitionRank::DenseRank, 2),
    ] {
        let mut candidates = Candidates::new(rank, 1);
        let mut key = Encoded::default();
        let mut steady = None;
        for round in 0..128 {
            let source = ids((0..2 * partitions).map(|row| round * 10 + row).collect());
            for row in 0..source.len() {
                key.clear();
                if partitions > 1 {
                    key.partition.resize(64, (row / 2) as u8);
                }
                key.order.resize(4096, 255 - round as u8);
                let old = capacities(&candidates);
                let scratch = key.partition.capacity() + key.order.capacity();
                offer(&mut candidates, &source, row, &mut key, 1);
                let new = capacities(&candidates);
                assert!(
                    new.0 + new.1 + key.partition.capacity() + key.order.capacity()
                        <= old.0 + old.1 + scratch
                );
            }
            finish(&mut candidates, &source, &control, 1);
            let (p, o) = capacities(&candidates);
            assert_eq!(p, if partitions == 1 { 0 } else { 128 });
            assert_eq!(o, 4096 * partitions as usize);
            let measured = (p, o, key.partition.capacity(), key.order.capacity());
            assert_eq!(*steady.get_or_insert(measured), measured);
        }
        let last = Arc::downgrade(&candidates.batches.last_key_value().unwrap().1.source);
        let actual = std::iter::from_fn(|| read(&mut candidates))
            .map(|a| value(&a))
            .collect::<Vec<_>>();
        let expected = (0..2 * partitions)
            .filter(|row| rank != PartitionRank::RowNumber || row % 2 == 0)
            .map(|row| 1270 + row)
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
        assert_eq!(capacities(&candidates), (0, 0));
        assert!(last.upgrade().is_none());
    }
}

fn nested_source(id: i32) -> (Arc<Chunk>, Buffer) {
    let backing = Buffer::from_vec(vec![b'a' + id as u8; 64 * 1024]);
    let mut builder = StringViewBuilder::new();
    let block = builder.append_block(backing.clone());
    builder.try_append_view(block, 1, 32).unwrap();
    builder.try_append_view(block, 1, 32).unwrap();
    builder.append_null();
    let views = Arc::new(builder.finish());
    let nested = Arc::new(StructArray::new(
        vec![Field::new("v", DataType::Utf8View, true)].into(),
        vec![views.clone()],
        Some(NullBuffer::from(vec![true, false, true])),
    ));
    let source = typed_fixture::columns(
        &["id", "text", "nested"],
        &[SlotId::new(1), SlotId::new(2), SlotId::new(3)],
        &[
            FunctionValueType::new(DataType::Int32, false),
            FunctionValueType::new(DataType::Utf8View, true),
            FunctionValueType::new(nested.data_type().clone(), true),
        ],
        vec![
            Arc::new(Int32Array::from(vec![id, id + 1, id + 2])),
            views,
            nested,
        ],
        3,
    );
    (Arc::new(source), backing)
}

fn view(source: &Chunk) -> &StringViewArray {
    source.columns()[1].as_any().downcast_ref().unwrap()
}

#[test]
fn shared_nested_views_detach_even_when_all_rows_win_then_follow_last_alias() {
    let control = control();
    let mut candidates = Candidates::new(PartitionRank::RowNumber, 1);
    let mut alias = None;
    for (batch, orders) in [[3, 3, 3], [2, 5, 4], [4, 1, 2]].into_iter().enumerate() {
        let (source, original) = nested_source((3 * batch) as i32);
        for (row, order) in orders.into_iter().enumerate() {
            let mut key = Encoded {
                partition: vec![row as u8],
                order: vec![order],
            };
            offer(&mut candidates, &source, row, &mut key, 1);
        }
        finish(&mut candidates, &source, &control, 1);
        drop(source);
        assert_eq!(original.strong_count(), 1);
        if batch == 0 {
            let kept = &candidates.batches[&0].source;
            let body = view(kept).data_buffers()[0].clone();
            let nested = kept.columns()[2]
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            let child = nested
                .column(0)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            assert_eq!(child.value(0), "a".repeat(32));
            assert_eq!(body.data_ptr(), child.data_buffers()[0].data_ptr());
            assert!(nested.is_null(1));
            assert!(child.is_null(2));
            alias = Some(body);
        }
        if batch == 1 {
            assert!(alias.as_ref().unwrap().strong_count() > 1);
        }
    }
    assert_eq!(alias.unwrap().strong_count(), 1);
    assert!(!candidates.batches.contains_key(&0));
    for expected in [3, 7, 8] {
        let address = read(&mut candidates).unwrap();
        assert_eq!(value(&address), expected);
        let text = view(&address.source);
        let nested = address.source.columns()[2]
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        match expected {
            3 => assert_eq!(text.value(address.row), "d".repeat(32)),
            7 => {
                assert_eq!(text.value(address.row), "g".repeat(32));
                assert!(nested.is_null(address.row));
            }
            _ => assert!(text.is_null(address.row)),
        }
    }
    assert!(read(&mut candidates).is_none());
}

fn id_key(id: i32) -> Encoded {
    Encoded {
        partition: vec![],
        order: ((id as u32) ^ (1 << 31)).to_be_bytes().to_vec(),
    }
}

fn long_values(n: usize) -> Arc<Chunk> {
    let mut views = StringViewBuilder::new();
    for id in 1..=n {
        let text = format!("{id:032}");
        let block = views.append_block(Buffer::from_vec(text.into_bytes()));
        views.try_append_view(block, 0, 32).unwrap();
    }
    Arc::new(typed_fixture::columns(
        &["id", "text"],
        &[SlotId::new(1), SlotId::new(2)],
        &[
            FunctionValueType::new(DataType::Int32, false),
            FunctionValueType::new(DataType::Utf8View, false),
        ],
        vec![
            Arc::new(Int32Array::from_iter_values(1..=n as i32)),
            Arc::new(views.finish()),
        ],
        n,
    ))
}

fn singleton(source: &Chunk, id: i32) -> Arc<Chunk> {
    let text = format!("{id:032}");
    let batch = RecordBatch::try_new(
        source.record_batch().schema(),
        vec![
            Arc::new(Int32Array::from(vec![id])),
            Arc::new(StringViewArray::from(vec![text.as_str()])),
        ],
    )
    .unwrap();
    Arc::new(Chunk::try_new_with_chunk_schema(batch, source.chunk_schema_ref()).unwrap())
}

#[test]
fn single_evictions_visit_only_batches_below_half_and_rewrite_linearly() {
    let control = control();
    for n in [8192, 16384] {
        let mut candidates = Candidates::new(PartitionRank::RowNumber, n);
        let source = long_values(n);
        let template = singleton(&source, 0);
        for row in 0..n {
            offer(
                &mut candidates,
                &source,
                row,
                &mut id_key((row + 1) as i32),
                1,
            );
        }
        finish(&mut candidates, &source, &control, 127);
        drop(source);
        assert_eq!(candidates.observations.initial, n);
        let mut base = n;
        for i in 1..n {
            let original = &candidates.batches[&0].source;
            let alias = Arc::downgrade(original);
            let visits = candidates.observations.visits;
            let id = -(i as i32);
            let incoming = singleton(&template, id);
            offer(&mut candidates, &incoming, 0, &mut id_key(id), 1);
            finish(&mut candidates, &incoming, &control, 127);
            let live = n - i;
            if 2 * live < base {
                assert_eq!(candidates.observations.visits - visits, live);
                assert!(alias.upgrade().is_none());
                base = live;
            } else {
                assert_eq!(candidates.observations.visits, visits);
                assert!(alias.upgrade().is_some());
            }
            if i.is_power_of_two() || i == n - 1 {
                let batch = &candidates.batches[&0];
                assert_eq!(batch.live.len(), live);
                assert_eq!(batch.source.len(), base);
                let actual = batch
                    .live
                    .values()
                    .map(|&row| view(&batch.source).value(row).parse::<usize>().unwrap())
                    .collect::<Vec<_>>();
                assert_eq!(actual, (1..=live).collect::<Vec<_>>());
            }
        }
        assert!(candidates.observations.rewrites < n);
        assert_eq!(
            candidates.observations.visits,
            n + candidates.observations.rewrites
        );
        assert_eq!(candidates.observations.other, n - 1);
        let first = candidates.batches[&0].source.clone();
        let retained = Arc::downgrade(&first);
        if n == 16384 {
            let id = -(n as i32);
            let incoming = singleton(&template, id);
            offer(&mut candidates, &incoming, 0, &mut id_key(id), 1);
            assert!(!candidates.batches.contains_key(&0));
            finish(&mut candidates, &incoming, &control, 1);
        }
        drop(first);
        assert_eq!(retained.upgrade().is_some(), n == 8192);
        let before = candidates.observations.rewrites + candidates.observations.other;
        let mut actual = Vec::new();
        while let Some(address) = read(&mut candidates) {
            let id = value(&address);
            assert_eq!(
                view(&address.source).value(address.row),
                format!("{id:032}")
            );
            actual.push(id);
        }
        let replacements = if n == 8192 { n - 1 } else { n };
        let mut expected = (1..=n as i32)
            .chain(-(replacements as i32)..0)
            .collect::<Vec<_>>();
        expected.sort();
        assert_eq!(actual, expected[..n]);
        assert_eq!(
            before,
            candidates.observations.rewrites + candidates.observations.other
        );
        assert!(retained.upgrade().is_none());
    }
}

#[test]
fn growth_refusal_leaves_the_original_input_and_partition_key_unclaimed() {
    use crate::exec::pipeline::driver_step::PublicationMemory;
    use novarocks_failure_types::{FailureClass, FailureProjection};
    let binding = crate::runtime::query_memory::limited_test_binding();
    let context = binding.memory_context();
    let mut held = context.growth();
    held.set_bytes((64 << 10) - 1).unwrap();
    let mut candidates = Candidates::new(PartitionRank::RowNumber, usize::MAX);
    let mut key = Encoded {
        partition: vec![5],
        order: vec![7],
    };
    let source = ids(vec![1]);
    let failure = candidates
        .insert(
            &source,
            0,
            &mut key,
            &mut StepWork::default(),
            1,
            &mut GrowthGate::synchronous(PublicationMemory::for_task(context)),
        )
        .unwrap_err();
    assert_eq!(failure.failure_fact().class(), FailureClass::Resource);
    assert_eq!(key.partition, [5]);
    assert_eq!(key.order, [7]);
    assert!(candidates.batches.is_empty() && candidates.partitions.is_empty());
    drop(held);
    assert_eq!(context.query().outstanding_growth_bytes(), 0);
}

#[test]
fn rewrite_wait_retains_one_post_and_one_selection_until_resume_or_cancel() {
    use crate::runtime::task::ExecutionFailure;
    for cancel in [false, true] {
        let pressure = crate::exec::pipeline::PressureTask::new(64 << 20);
        let stage = pressure.task.open_child("SortOperator").unwrap();
        let pool = pressure.task.query().pool();
        let capacity = pool.capacity_bytes();
        let mut held = pressure.task.growth();
        held.set_bytes(novarocks_memory::MemoryTrackingContext::TASK_GUARANTEE_BYTES as u64)
            .unwrap();
        let source = long_values(8);
        let original = Arc::downgrade(&source);
        let mut candidates = Candidates::new(PartitionRank::RowNumber, 4);
        for row in 0..8 {
            offer(&mut candidates, &source, row, &mut id_key(-(row as i32)), 1);
        }
        let control = control();
        let schema = source.chunk_schema_ref();
        let creation = SortCreation::new(control.construction_factory().unwrap(), &schema);
        let advance = |candidates: &mut Candidates, limit| {
            pressure.growth_step(|ctx| {
                ctx.with_growth(Some(&stage), |work, gate| {
                    candidates.finish_batch(&source, &creation, &control, work, limit, gate)
                })
            })
        };
        let (done, wait) = advance(&mut candidates, 5).unwrap();
        assert!(!done && wait.is_none());
        assert_eq!(candidates.observations.visits, 4);
        pool.publish_capacity_bytes(1);
        let (done, wait) = advance(&mut candidates, 1).unwrap();
        assert!(!done && wait.is_some());
        let posted = pool.outstanding_growth_bytes() - held.remaining_bytes();
        assert!(posted > 0);
        assert!(advance(&mut candidates, 1).unwrap().1.is_some());
        assert_eq!(
            pool.outstanding_growth_bytes() - held.remaining_bytes(),
            posted
        );
        assert_eq!(candidates.observations.visits, 4);
        assert!(Arc::ptr_eq(&source, &candidates.batches[&0].source));
        if cancel {
            let failure = ExecutionFailure::from(KernelFailure::Cancelled);
            pressure.state.error_state().set_error(failure.clone());
            assert!(
                advance(&mut candidates, 1)
                    .err()
                    .unwrap()
                    .same_occurrence(&failure)
            );
            assert_eq!(candidates.observations.initial, 0);
        }
        pool.publish_capacity_bytes(capacity);
        pressure.pump.dispatch();
        if !cancel {
            let (done, wait) = advance(&mut candidates, 1).unwrap();
            assert!(done && wait.is_none());
            assert_eq!(candidates.observations.visits, 4);
            assert_eq!(candidates.observations.initial, 4);
            let actual = std::iter::from_fn(|| read(&mut candidates))
                .map(|a| value(&a))
                .collect::<Vec<_>>();
            assert_eq!(actual, [8, 7, 6, 5]);
        }
        drop((candidates, source, held));
        assert!(original.upgrade().is_none());
        assert_eq!(pool.outstanding_growth_bytes(), 0);
        pressure.runtime.shutdown_driver_execution().unwrap();
    }
}

#[test]
fn wide_partition_keys_and_late_peer_ownership_end_per_lane() {
    for rank in [
        PartitionRank::RowNumber,
        PartitionRank::Rank,
        PartitionRank::DenseRank,
    ] {
        let mut lanes = [0, 1].map(|_| (Candidates::new(rank, 1), Encoded::default(), control()));
        for round in 0..=32 {
            for (lane, (rows, key, control)) in lanes.iter_mut().enumerate() {
                let batch = ids(vec![lane as i32 * 100 + round]);
                key.clear();
                key.partition.resize(64, lane as u8);
                // The final arrival ties the winner from a previous batch.
                key.order.resize(4096, 31u8.saturating_sub(round as u8));
                let before = capacities(rows);
                let available =
                    before.0 + before.1 + key.partition.capacity() + key.order.capacity();
                offer(rows, &batch, 0, key, 1);
                finish(rows, &batch, control, 1);
                assert_eq!(capacities(rows), (64, 4096));
                assert!(64 + 4096 + key.partition.capacity() + key.order.capacity() <= available);
            }
        }
        let last = lanes
            .each_ref()
            .map(|(rows, _, _)| Arc::downgrade(&rows.batches.last_key_value().unwrap().1.source));
        for (lane, (rows, _, _)) in lanes.iter_mut().enumerate() {
            assert!(last[lane].upgrade().is_some());
            let actual = std::iter::from_fn(|| read(rows))
                .map(|a| value(&a))
                .collect::<Vec<_>>();
            let first = lane as i32 * 100 + 31;
            assert_eq!(
                actual,
                if rank == PartitionRank::RowNumber {
                    vec![first]
                } else {
                    vec![first, first + 1]
                }
            );
            assert_eq!(capacities(rows), (0, 0));
            assert!(last[lane].upgrade().is_none());
        }
    }
}
