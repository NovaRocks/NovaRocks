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

use super::*;
#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use crate::{
    exec::{
        chunk::typed_fixture,
        hash_table::key_index::{
            BulkBuildGraph, BulkClaim, BulkDomain, BulkInput, BulkMatch, CaptureWork,
            CompleteInput, EvaluatedPage, IndexPurpose,
        },
        pipeline::{
            driver_step::{DriverTurn, WorkPages},
            operator::{
                InputConstructionOwner, input_construction::try_runtime_input_construction_factory,
            },
            pipeline::representation_construction_profile,
        },
    },
    runtime::{
        runtime_state::RuntimeErrorState, tracked_state_allocator::expression_allocation_host,
    },
};
use arrow::{
    array::{ArrayRef, Float64Array, Int64Array},
    datatypes::Schema,
};
use novarocks_connector_api::connector::{ENGINE_OUTPUT_POLICY, ScanOutputPolicy};
use novarocks_functions::KernelEvaluationControl;
use std::num::{NonZeroU32, NonZeroU64};

struct Control;

impl KernelEvaluationControl for Control {
    fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
        panic!("a local content test must never sleep")
    }
}

pub(super) fn work_owner() -> (Box<dyn InputConstructionOwner>, Arc<LayoutProbe>) {
    let tracker = LayoutProbe::new("content apply original test tracker");
    let factory = try_runtime_input_construction_factory(
        representation_construction_profile().unwrap(),
        tracker.clone(),
        Arc::new(RuntimeErrorState::default()),
    )
    .unwrap();
    let layout = typed_fixture::layout(Arc::new(Schema::empty()), &[], &[]);
    let schema = factory.create_compiled_chunk_schema(&layout).unwrap();
    (factory.begin_typed_construction(&schema).unwrap(), tracker)
}

pub(super) fn ports<'a>(
    owner: &'a dyn InputConstructionOwner,
    tracker: Arc<LayoutProbe>,
) -> BulkWork<'a> {
    BulkWork {
        owner,
        allocator: AggregateAllocator::new(tracker.clone()),
        host: expression_allocation_host(tracker),
        control: &Control,
    }
}

pub(super) fn work_pages(rows: u32) -> WorkPages {
    WorkPages::new(ScanOutputPolicy {
        max_rows: NonZeroU32::new(rows).unwrap(),
        ..ENGINE_OUTPUT_POLICY
    })
}

pub(super) fn with_content_page<T>(
    pages: WorkPages,
    used: usize,
    conversions: &mut ValueConversionContext,
    run: impl FnOnce(&mut DriverStep<'_>) -> T,
) -> T {
    let control = RuntimeErrorState::default();
    let mut turn = DriverTurn::with_pages(NonZeroU64::MIN, pages);
    let mut ctx = DriverStep::new(&control, &mut turn, conversions);
    assert_eq!(ctx.step_work().take(pages.rows(), used), used);
    run(&mut ctx)
}

fn build_index(arrays: &[ArrayRef], events: Vec<i8>, work: &BulkWork<'_>) -> ContentApplyIndex {
    let types: Vec<_> = arrays
        .iter()
        .map(|array| FunctionValueType::new(array.data_type().clone(), true))
        .collect();
    let spec = content_spec(&types, work).unwrap();
    let domain = BulkDomain::new(&spec, work.owner, work.control).unwrap();
    let capture = CaptureWork {
        owner: work.owner,
        allocator: work.allocator.clone(),
        host: work.host.clone(),
        control: work.control,
    };
    let mut captures = Vec::new();
    let mut sealed_weights = Vec::new();
    let midpoint = events.len() / 2;
    for range in [0..midpoint, midpoint..events.len()] {
        let mut writer = domain.begin_capture(&capture).unwrap();
        let mut weights = CapturedWeights::new(work.allocator.clone());
        if !range.is_empty() {
            let arrays: Vec<_> = arrays
                .iter()
                .map(|array| array.slice(range.start, range.len()))
                .collect();
            let readable = ReachableRows::all(range.len())
                .materialize(&mut |_| Ok::<_, ExecutionFailure>(()))
                .unwrap();
            let rows: Vec<_> = (0..range.len()).collect();
            let page = writer
                .push_evaluated(
                    EvaluatedPage {
                        arrays: &arrays,
                        bindings: &types,
                        readable: &readable,
                        occurrences: &rows,
                    },
                    &mut ValueConversionContext::default(),
                    &capture,
                )
                .unwrap();
            weights
                .record(page, &Int8Array::from(events[range].to_vec()), work)
                .unwrap();
        }
        captures.push(writer.seal(&capture).unwrap());
        sealed_weights.push(weights);
    }
    let complete = CompleteInput::from_captures(
        BulkInput::new(&domain, captures, &capture).unwrap(),
        IndexPurpose::KeyIds,
        &capture,
    )
    .unwrap();
    let positions = NonZeroUsize::new(2).unwrap();
    let graph = BulkBuildGraph::begin(complete, positions, work).unwrap();
    while let BulkClaim::Step(mut step) = graph.claim(work).unwrap() {
        while !step.advance(17, work).unwrap().is_done() {}
        let mut complete = step.finish().unwrap();
        graph.complete(&mut complete, work).unwrap();
    }
    let ready = graph.take_ready(work).unwrap().unwrap();
    let mut finalizer = WeightFinalizer::new(ready, sealed_weights, work).unwrap();
    let mut conversions = ValueConversionContext::default();
    loop {
        let finished = with_content_page(work_pages(2), 1, &mut conversions, |ctx| {
            let finished = finalizer.advance(ctx, work).unwrap();
            let visits = ctx.step_work().visits();
            if finished {
                assert!(visits <= 2);
            } else {
                assert_eq!(visits, 2);
            }
            finished
        });
        if finished {
            break;
        }
    }
    finalizer.finish(work).unwrap()
}

fn probe(index: &ContentApplyIndex, arrays: &[ArrayRef], work: &BulkWork<'_>) -> Vec<BulkMatch> {
    let len = arrays[0].len();
    let readable = ReachableRows::all(len)
        .materialize(&mut |_| Ok::<_, ExecutionFailure>(()))
        .unwrap();
    let rows: Vec<_> = (0..len).collect();
    let input = KeyInput::new_for_spec(
        index.spec(),
        arrays,
        index.spec().types(),
        &readable,
        &rows,
        &mut ValueConversionContext::default(),
        work.owner,
        &|| Ok(()),
    )
    .unwrap();
    let prepared =
        PreparedKeyBatch::from_captured(index.spec(), &input, work.allocator.clone(), &|| Ok(()))
            .unwrap();
    index
        .probe(&prepared, 0..len, work)
        .unwrap()
        .matches()
        .to_vec()
}

fn found(value: BulkMatch) -> BulkKey {
    match value {
        BulkMatch::Found(key) => key,
        other => panic!("expected a content key, found {other:?}"),
    }
}

#[test]
fn net_weights_drive_distinct_location_selection_and_tail_counts() {
    let (owner, tracker) = work_owner();
    let work = ports(owner.as_ref(), tracker);
    let index = build_index(
        &[Arc::new(Int64Array::from(vec![1, 1, 1, 2, 2, 3, 3, 4, 4]))],
        vec![-1, -1, 1, -1, -1, 1, 1, 1, -1],
        &work,
    );
    let matches = probe(
        &index,
        &[Arc::new(Int64Array::from(vec![1, 2, 4, 5]))],
        &work,
    );
    assert_eq!(matches[3], BulkMatch::Miss);
    let one = found(matches[0]);
    let two = found(matches[1]);
    assert!(index.select_position(one, "file-a", 10).unwrap());
    assert!(!index.select_position(one, "file-a", 11).unwrap());
    assert!(!index.select_position(two, "file-a", 10).unwrap());
    assert!(index.select_position(two, "file-b", 10).unwrap());
    assert!(!index.select_position(two, "file-b", 10).unwrap());
    assert!(
        !index
            .select_position(found(matches[2]), "file-a", 12)
            .unwrap()
    );

    let demand = index.export_demand(0..index.len(), &work).unwrap();
    let mut demand_values = demand.arrays()[0]
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .values()
        .to_vec();
    demand_values.sort_unstable();
    assert_eq!(demand_values, [1, 2]);

    let mut tail = ContentApplyTail::new(0..index.len(), &index).unwrap();
    let mut inserted = Vec::new();
    let mut conversions = ValueConversionContext::default();
    let page_rows = NonZeroUsize::new(1).unwrap();
    let pages = work_pages(2);
    while tail.counts().is_none() {
        let page = with_content_page(pages, 1, &mut conversions, |ctx| {
            tail.next_page(&index, page_rows, ctx, &work, || Ok(false))
                .unwrap()
        });
        if let Some(page) = page {
            let values = page.arrays()[0]
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(values.len(), 1);
            inserted.push(values.value(0));
        }
    }
    assert_eq!(inserted, [3, 3]);
    let counts = tail.counts().unwrap();
    assert_eq!(
        (
            counts.requested(),
            counts.matched(),
            counts.insufficient_keys()
        ),
        (3, 2, 1)
    );
    assert_ne!(counts.fingerprint(), 0);
}

#[test]
fn weights_follow_their_own_rows_when_keys_are_grouped_by_partition() {
    let (owner, tracker) = work_owner();
    let work = ports(owner.as_ref(), tracker);
    // Interleaved keys too far apart for direct integer storage. Even keys are
    // inserted four times and odd keys are deleted four times.
    let key = |key: i64| key * 1_000_003_000;
    let index = build_index(
        &[Arc::new(Int64Array::from_iter_values(
            (0..64).map(|row| key(row % 16)),
        ))],
        (0..64)
            .map(|row| if row % 2 == 0 { 1 } else { -1 })
            .collect(),
        &work,
    );
    let values = |arrays: &[ArrayRef]| {
        arrays[0]
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .to_vec()
    };
    let demand = index.export_demand(0..index.len(), &work).unwrap();
    let mut deleted = values(demand.arrays());
    deleted.sort_unstable();
    assert_eq!(deleted, (0..8).map(|n| key(2 * n + 1)).collect::<Vec<_>>());

    let mut tail = ContentApplyTail::new(0..index.len(), &index).unwrap();
    let mut inserted = Vec::new();
    let mut conversions = ValueConversionContext::default();
    while tail.counts().is_none() {
        let page = with_content_page(work_pages(9), 1, &mut conversions, |ctx| {
            tail.next_page(&index, NonZeroUsize::new(4).unwrap(), ctx, &work, || {
                Ok(false)
            })
            .unwrap()
        });
        inserted.extend(page.iter().flat_map(|page| values(page.arrays())));
    }
    inserted.sort_unstable();
    let expected: Vec<_> = (0..32).map(|row| key(row / 4 * 2)).collect();
    assert_eq!(inserted, expected);
    let counts = tail.counts().unwrap();
    assert_eq!((counts.requested(), counts.insufficient_keys()), (32, 8));
}

#[test]
fn tail_bounds_zero_weight_visits_in_output_and_verification() {
    let (owner, tracker) = work_owner();
    let work = ports(owner.as_ref(), tracker);
    let index = build_index(
        &[Arc::new(Int64Array::from(vec![10, 10, 20, 20, 30, 30]))],
        vec![1, -1, 1, -1, 1, -1],
        &work,
    );
    assert_eq!(index.len(), 3);
    let keys = 0..index.len();
    let mut output = ContentApplyTail::new(keys.clone(), &index).unwrap();
    let mut prefix = ContentApplyTail::new(keys, &index).unwrap();
    let mut conversions = ValueConversionContext::default();
    let output_rows = NonZeroUsize::new(3).unwrap();
    let pages = work_pages(1);
    for next in 1..=3 {
        for (already_used, expected) in [(1, next - 1), (0, next)] {
            with_content_page(pages, already_used, &mut conversions, |ctx| {
                let page = output
                    .next_page(&index, output_rows, ctx, &work, || {
                        panic!("zero insertion weight cannot produce an output candidate")
                    })
                    .unwrap();
                assert!(page.is_none());
                assert_eq!(output.next, expected);
            });
            with_content_page(pages, already_used, &mut conversions, |ctx| {
                prefix.verify_next(&index, ctx, &work).unwrap();
                assert_eq!(prefix.next, expected);
            });
        }
        assert_eq!(output.counts().is_some(), next == 3);
        assert_eq!(prefix.counts().is_some(), next == 3);
    }
    assert_eq!(output.counts(), prefix.counts());
}

#[test]
fn read_only_prefix_survives_later_visible_weight_cancellation() {
    let (owner, tracker) = work_owner();
    let work = ports(owner.as_ref(), tracker);
    let value = |rows| Arc::new(Int64Array::from(rows)) as ArrayRef;
    let compare = |index: &ContentApplyIndex| {
        let mut proof = ContentApplyTail::new(0..index.len(), index).unwrap();
        let mut conversions = ValueConversionContext::default();
        while proof.counts().is_none() {
            with_content_page(work_pages(1), 0, &mut conversions, |ctx| {
                proof.verify_next(index, ctx, &work).unwrap();
            });
        }
        proof.counts().unwrap()
    };
    // A changed the group value from 30 to 60. S is missing its 30.
    let prefix = build_index(&[value(vec![30, 60])], vec![-1, 1], &work);
    let missing = compare(&prefix);
    assert_eq!(
        (
            missing.requested(),
            missing.matched(),
            missing.insufficient_keys()
        ),
        (1, 0, 1)
    );
    assert_ne!(missing.fingerprint(), 0);

    // The next T change returned the original value. A final zero result is
    // insufficient to prove that the independently required prefix matched S.
    let final_index = build_index(&[value(vec![30, 60, 60, 30])], vec![-1, 1, -1, 1], &work);
    assert_eq!(compare(&final_index), DeleteVerificationCounts::ZERO);

    // A matched physical row satisfies exactly one demanded bag occurrence.
    let duplicate_prefix = build_index(&[value(vec![30, 30, 60])], vec![-1, -1, 1], &work);
    let match_key = found(probe(&duplicate_prefix, &[value(vec![30])], &work)[0]);
    assert!(
        duplicate_prefix
            .select_position(match_key, "selected.parquet", 4)
            .unwrap()
    );
    assert!(
        !duplicate_prefix
            .select_position(match_key, "selected.parquet", 4)
            .unwrap()
    );
    let partially_matched = compare(&duplicate_prefix);
    assert_eq!(
        (partially_matched.requested(), partially_matched.matched()),
        (2, 1)
    );
}

#[test]
fn content_index_keeps_signed_zero_and_coalesces_nan_and_null() {
    let (owner, tracker) = work_owner();
    let work = ports(owner.as_ref(), tracker);
    let values: ArrayRef = Arc::new(Float64Array::from(vec![
        Some(0.0),
        Some(-0.0),
        Some(f64::from_bits(0x7ff8_0000_0000_0001)),
        Some(f64::from_bits(0xfff8_0000_0000_0002)),
        None,
        None,
    ]));
    let index = build_index(
        std::slice::from_ref(&values),
        vec![1, -1, 1, -1, -1, -1],
        &work,
    );
    let matches = probe(&index, &[values], &work);
    assert_ne!(matches[0], matches[1]);
    assert_eq!(matches[2], matches[3]);
    assert_eq!(matches[4], matches[5]);
    assert_eq!(index.insertion_weight(found(matches[0])).unwrap(), 1);
    assert_eq!(index.insertion_weight(found(matches[2])).unwrap(), 0);
    assert!(index.select_position(found(matches[1]), "file", 0).unwrap());
    assert!(index.select_position(found(matches[4]), "file", 1).unwrap());
    assert!(index.select_position(found(matches[5]), "file", 2).unwrap());
    assert!(!index.select_position(found(matches[5]), "file", 3).unwrap());
}

#[test]
fn empty_original_input_and_empty_tail_unit_report_zero() {
    let (owner, tracker) = work_owner();
    let work = ports(owner.as_ref(), tracker);
    let index = build_index(
        &[Arc::new(Int64Array::from(Vec::<i64>::new()))],
        vec![],
        &work,
    );
    assert_eq!(index.len(), 0);
    let tail = ContentApplyTail::new(0..0, &index).unwrap();
    assert_eq!(tail.counts(), Some(DeleteVerificationCounts::ZERO));
}

#[test]
fn net_weight_overflow_is_a_failure() {
    assert!(add_weight(i64::MAX, 1).is_err());
    assert!(add_weight(i64::MIN, -1).is_err());
}

mod graph;
