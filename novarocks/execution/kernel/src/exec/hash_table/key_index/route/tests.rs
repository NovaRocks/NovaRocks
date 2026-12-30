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
    IndexPurpose, KeySpec, NullPolicy, PreparedKeyBatch,
    bulk::CompleteInput,
    capture::{BulkDomain, BulkInput, CaptureWork, EvaluatedPage},
    hash_batch,
};
use super::*;
use crate::{
    exec::{
        hash_table::{allocation::AggregateAllocator, key_index::BulkWork},
        pipeline::operator::ConstructionFailure,
    },
    runtime::{layout_probe::LayoutProbe, tracked_state_allocator::expression_allocation_host},
};
use arrow::{
    array::{ArrayRef, Int64Array},
    datatypes::DataType,
};
use novarocks_functions::KernelFailure;
use novarocks_scalar_types::FunctionValueType;
use novarocks_value_arrays::{
    batch::hash::HashScratch, decode::ValueConversionContext, reachability::ReachableRows,
};
use std::{
    alloc::Layout,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

/// Takes one from `left`, or reports that none remains.
fn take_one(left: &AtomicUsize) -> bool {
    left.try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
        left.checked_sub(1)
    })
    .is_ok()
}

pub(in super::super) struct Control;
impl KernelEvaluationControl for Control {
    fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
        panic!("key construction never waits")
    }
}

/// Stops at a chosen checkpoint, wherever the operation has got to.
pub(in super::super) struct StopAfter(AtomicUsize);
impl StopAfter {
    pub(in super::super) fn new(checkpoints: usize) -> Self {
        Self(AtomicUsize::new(checkpoints))
    }
}
impl KernelEvaluationControl for StopAfter {
    fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
        if take_one(&self.0) {
            Ok(())
        } else {
            Err(KernelFailure::DeadlineExceeded)
        }
    }
    fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
        panic!("key construction never waits")
    }
}

/// Refuses the allocation request after a chosen number of admitted ones.
pub(in super::super) struct RefuseAfter<'a> {
    original: &'a dyn InputConstructionOwner,
    left: AtomicUsize,
}
impl<'a> RefuseAfter<'a> {
    pub(in super::super) fn new(original: &'a dyn InputConstructionOwner, admitted: usize) -> Self {
        Self {
            original,
            left: AtomicUsize::new(admitted),
        }
    }
    pub(in super::super) fn cause() -> ExecutionFailure {
        ConstructionFailure::Control(novarocks_scalar_types::CompileControlError::ResourceExhausted)
            .into()
    }
}
impl InputConstructionOwner for RefuseAfter<'_> {
    fn storage_lifetime(&self) -> ValueTypeStorageLifetime {
        self.original.storage_lifetime()
    }
    fn request(&self, layout: Layout) -> Result<(), ConstructionFailure> {
        if take_one(&self.left) {
            self.original.request(layout)
        } else {
            Err(Self::cause().into())
        }
    }
    fn observe_opaque_upper_bound(&self, bytes: usize) -> Result<(), ConstructionFailure> {
        self.original.observe_opaque_upper_bound(bytes)
    }
    fn observe(
        &self,
        occurrence: usize,
        path: &[crate::exec::chunk::ArrayPathStep],
        step: crate::exec::chunk::ArrayNormalizationStep<'_>,
    ) -> Result<(), ConstructionFailure> {
        self.original.observe(occurrence, path, step)
    }
}

pub(in super::super) struct Fixture {
    pub(in super::super) owner: Box<dyn InputConstructionOwner>,
    pub(in super::super) tracker: Arc<LayoutProbe>,
}

impl Fixture {
    pub(in super::super) fn new() -> Self {
        let tracker = LayoutProbe::new("bulk key construction");
        let factory = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            tracker.clone(),
            Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default()),
        )
        .unwrap();
        let layout = crate::exec::chunk::typed_fixture::layout(
            Arc::new(arrow::datatypes::Schema::empty()),
            &[],
            &[],
        );
        let schema = factory.create_compiled_chunk_schema(&layout).unwrap();
        Self {
            owner: factory.begin_typed_construction(&schema).unwrap(),
            tracker,
        }
    }

    /// Whether nothing outlives the owner. The owner keeps every admitted
    /// request until its last storage lifetime ends.
    pub(in super::super) fn leaves_nothing(self) -> bool {
        drop(self.owner);
        self.tracker.current() == 0
    }

    pub(in super::super) fn work(&self) -> BulkWork<'_> {
        self.work_under(self.owner.as_ref(), &Control)
    }

    pub(in super::super) fn work_under<'a>(
        &'a self,
        owner: &'a dyn InputConstructionOwner,
        control: &'a dyn KernelEvaluationControl,
    ) -> BulkWork<'a> {
        BulkWork {
            owner,
            allocator: AggregateAllocator::new(self.tracker.clone()),
            host: expression_allocation_host(self.tracker.clone()),
            control,
        }
    }

    /// One sealed capture run per entry of `runs`, and one page per slice.
    pub(in super::super) fn capture(
        &self,
        runs: &[&[&[Option<i64>]]],
        nulls: NullPolicy,
        purpose: IndexPurpose,
        forced_hash: Option<u64>,
    ) -> CompleteInput {
        let owner = self.owner.as_ref();
        let ty = FunctionValueType::new(DataType::Int64, true);
        let spec = KeySpec::new(std::slice::from_ref(&ty), &[nulls], owner, &|| Ok(())).unwrap();
        let domain = match forced_hash {
            Some(hash) => {
                BulkDomain::new_forced_hash_for_test(&spec, owner, &Control, hash).unwrap()
            }
            None => BulkDomain::new(&spec, owner, &Control).unwrap(),
        };
        let ports = CaptureWork {
            owner,
            allocator: AggregateAllocator::new(self.tracker.clone()),
            host: expression_allocation_host(self.tracker.clone()),
            control: &Control,
        };
        let mut sealed = Vec::new();
        for pages in runs {
            let mut builder = domain.begin_capture(&ports).unwrap();
            for values in *pages {
                let array: ArrayRef = Arc::new(Int64Array::from(values.to_vec()));
                let readable = ReachableRows::all(array.len())
                    .materialize_observed(
                        &mut |layout| owner.request(layout).map_err(ExecutionFailure::from),
                        &mut |_| Ok(()),
                    )
                    .unwrap();
                let occurrences: Vec<usize> = (0..values.len()).collect();
                builder
                    .push_evaluated(
                        EvaluatedPage {
                            arrays: &[array],
                            bindings: std::slice::from_ref(&ty),
                            readable: &readable,
                            occurrences: &occurrences,
                        },
                        &mut ValueConversionContext::default(),
                        &ports,
                    )
                    .unwrap();
            }
            sealed.push(builder.seal(&ports).unwrap());
        }
        let input = BulkInput::new(&domain, sealed, &ports).unwrap();
        CompleteInput::from_captures(input, purpose, &ports).unwrap()
    }
}

/// A hash that the layout sends to `partition`.
fn hash_in(layout: HashLayout, partition: usize) -> u64 {
    (0..58)
        .map(|shift| (partition as u64) << shift)
        .find(|&hash| layout.route(hash) == partition)
        .unwrap()
}

/// Routes keys whose partition is written down by the test.
fn route(
    keys: &[Option<i64>],
    range: Range<usize>,
    nulls: NullPolicy,
    partition_of: impl Fn(Option<i64>) -> usize,
) -> PageRoute {
    let fixture = Fixture::new();
    let work = fixture.work();
    let layout = HashLayout::for_bulk(2, keys.len().max(1));
    assert_eq!(layout.partitions(), 4);
    let input = fixture.capture(&[&[keys]], nulls, IndexPurpose::KeyIds, None);
    let page = input.runs().run(0).unwrap().page(0).unwrap();
    let prepared = PreparedKeyBatch::from_captured(
        input.stats().domain().spec(),
        page.input(),
        work.allocator.clone(),
        &|| Ok(()),
    )
    .unwrap();
    let hashes = hash_batch(
        &prepared,
        input.stats().domain().policy(),
        &mut HashScratch::new(),
        work.owner,
        &|| Ok(()),
    )
    .unwrap()
    .with_hashes_for_test(
        &keys
            .iter()
            .map(|&key| hash_in(layout, partition_of(key)))
            .collect::<Vec<_>>(),
    );
    let route =
        PageRoute::new(page.id(), &hashes, range, layout, work.owner, work.control).unwrap();
    assert_eq!(route.page(), page.id());
    route
}

fn groups(route: &PageRoute) -> [Vec<u32>; 4] {
    std::array::from_fn(|partition| route.partition(partition).unwrap().to_vec())
}

fn example_partition(key: Option<i64>) -> usize {
    match key.unwrap() {
        101 | 105 => 0,
        202 | 204 => 1,
        303 => 2,
        key => panic!("no partition written for {key}"),
    }
}

#[test]
fn rows_are_grouped_by_partition_in_input_order_for_interleaved_and_clustered_keys() {
    let interleaved = [101, 202, 101, 303, 204, 105, 303, 101].map(Some);
    let routed = route(&interleaved, 0..8, NullPolicy::Equal, example_partition);
    assert_eq!(routed.offsets, [0, 4, 6, 8, 8]);
    assert_eq!(
        groups(&routed),
        [vec![0, 2, 5, 7], vec![1, 4], vec![3, 6], vec![]]
    );
    assert_eq!(
        (routed.start(), routed.length(), routed.rows().len()),
        (0, 8, 8)
    );

    let clustered = [101, 101, 101, 105, 202, 204, 303, 303].map(Some);
    let routed = route(&clustered, 0..8, NullPolicy::Equal, example_partition);
    assert_eq!(routed.offsets, [0, 4, 6, 8, 8]);
    assert_eq!(
        groups(&routed),
        [vec![0, 1, 2, 3], vec![4, 5], vec![6, 7], vec![]]
    );
}

#[test]
fn a_later_segment_keeps_relative_rows_and_only_the_null_policy_excludes_rows() {
    let keys = [Some(0), Some(3), None, Some(1), None, Some(3), Some(0)];
    let partition_of = |key: Option<i64>| key.map_or(1, |key| key as usize);
    let equal = route(&keys, 2..7, NullPolicy::Equal, partition_of);
    assert_eq!(
        (equal.start(), equal.length(), equal.rows().len()),
        (2, 5, 5)
    );
    assert_eq!(groups(&equal), [vec![4], vec![0, 1, 2], vec![], vec![3]]);

    let unmatchable = route(&keys, 2..7, NullPolicy::Unmatchable, partition_of);
    assert_eq!((unmatchable.length(), unmatchable.rows().len()), (5, 3));
    assert_eq!(groups(&unmatchable), [vec![4], vec![1], vec![], vec![3]]);

    // A zero hash is a hash like any other, not an excluded row.
    let zero = route(&keys, 0..7, NullPolicy::Unmatchable, |_| 0);
    assert_eq!(groups(&zero), [vec![0, 1, 3, 5, 6], vec![], vec![], vec![]]);
}

#[test]
fn empty_and_excluded_segments_keep_their_source_range_without_row_storage() {
    for (keys, range) in [
        (vec![None, None, None], 0..3),
        (vec![Some(1), None], 1..2),
        (vec![Some(1), Some(2)], 1..1),
    ] {
        let routed = route(&keys, range.clone(), NullPolicy::Unmatchable, |_| 3);
        assert_eq!(
            (routed.start(), routed.length()),
            (range.start, range.len())
        );
        assert_eq!(routed.rows().len(), 0);
        assert_eq!(groups(&routed), [const { Vec::<u32>::new() }; 4]);
        assert_eq!((routed.offsets.capacity(), routed.rows.capacity()), (0, 0));
    }
}

#[test]
fn single_partition_and_more_partitions_than_rows_cover_every_row_once() {
    let fixture = Fixture::new();
    let work = fixture.work();
    let keys: Vec<_> = (0..700).map(|key| (key % 9 != 4).then_some(key)).collect();
    let input = fixture.capture(
        &[&[&keys]],
        NullPolicy::Unmatchable,
        IndexPurpose::KeyIds,
        None,
    );
    let page = input.runs().run(0).unwrap().page(0).unwrap();
    for bits in [0, 3, 12] {
        let layout = HashLayout::for_bulk(bits, keys.len());
        let routed = PageRoute::new(
            page.id(),
            page.hashes(),
            0..keys.len(),
            layout,
            work.owner,
            work.control,
        )
        .unwrap();
        let mut seen = Vec::new();
        for partition in 0..layout.partitions() {
            let rows = routed.partition(partition).unwrap();
            assert!(rows.is_sorted());
            for &row in rows {
                assert_eq!(
                    layout.route(page.hashes().hash(row as usize).unwrap()),
                    partition
                );
                seen.push(row as usize);
            }
        }
        seen.sort_unstable();
        let expected: Vec<_> = (0..keys.len()).filter(|row| row % 9 != 4).collect();
        assert_eq!(seen, expected);
        assert!(routed.partition(layout.partitions()).is_err());
    }
}

#[test]
fn a_refused_request_or_stop_returns_its_original_cause_and_no_directory() {
    let fixture = Fixture::new();
    let keys: Vec<_> = (0..600).map(Some).collect();
    let input = fixture.capture(&[&[&keys]], NullPolicy::Equal, IndexPurpose::KeyIds, None);
    let page = input.runs().run(0).unwrap().page(0).unwrap();
    let layout = HashLayout::for_bulk(2, keys.len());
    let build = |owner: &dyn InputConstructionOwner, control: &dyn KernelEvaluationControl| {
        PageRoute::new(page.id(), page.hashes(), 0..600, layout, owner, control).err()
    };
    for admitted in 0..2 {
        let attempt = Fixture::new();
        let owner = RefuseAfter::new(attempt.owner.as_ref(), admitted);
        assert_eq!(build(&owner, &Control), Some(RefuseAfter::cause()));
        assert!(attempt.leaves_nothing());
    }
    for checkpoints in [0, 1, 3, 5] {
        let attempt = Fixture::new();
        assert_eq!(
            build(attempt.owner.as_ref(), &StopAfter::new(checkpoints)),
            Some(KernelFailure::DeadlineExceeded.into())
        );
        assert!(attempt.leaves_nothing());
    }
    assert!(build(fixture.owner.as_ref(), &Control).is_none());
}
