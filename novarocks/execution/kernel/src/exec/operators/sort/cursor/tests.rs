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
//! Cursor custody and prefix acceptance use production segments and candidates.
use super::*;
use crate::{
    exec::{
        chunk::typed_fixture,
        operators::{
            aggregate_fixture::runtime_construction_factory, sort::creation::SortCreation,
        },
    },
    runtime::{layout_probe::LayoutProbe, runtime_state::RuntimeErrorState},
};
use arrow::{array::Int32Array, datatypes::DataType};
use novarocks_connector_api::connector::{ENGINE_OUTPUT_POLICY, ScanOutputPolicy};
use novarocks_local_program::{PartitionRank, SlotId};
use novarocks_scalar_types::FunctionValueType;
use std::num::NonZeroU32;

fn input(ids: &[i32]) -> Arc<Chunk> {
    Arc::new(typed_fixture::columns(
        &["id"],
        &[SlotId::new(1)],
        &[FunctionValueType::new(DataType::Int32, false)],
        vec![Arc::new(Int32Array::from(ids.to_vec()))],
        ids.len(),
    ))
}

fn control() -> RuntimeKernelControl {
    let error = Arc::new(RuntimeErrorState::default());
    let mut control = RuntimeKernelControl::new(error.clone());
    control.bind_construction_factory(runtime_construction_factory(
        LayoutProbe::new("sort cursor"),
        error,
    ));
    control
}

fn pages(cap: u32) -> WorkPages {
    WorkPages::new(ScanOutputPolicy {
        max_rows: NonZeroU32::new(cap).unwrap(),
        ..ENGINE_OUTPUT_POLICY
    })
}

fn feed(runs: &mut Runs, source: &Arc<Chunk>, pages: WorkPages) {
    let mut encoder = Encoder::default();
    let values = source.columns()[0]
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    while encoder.row < source.len() {
        encoder.key.order.push(values.value(encoder.row) as u8);
        while !runs
            .append(
                source,
                &encoder,
                &mut StepWork::default(),
                pages,
                &mut GrowthGate::default(),
            )
            .unwrap()
        {}
        encoder.advance();
    }
}

fn complete(mut runs: Runs, memory: Option<MemoryTrackingContext>) -> SortedCursor {
    loop {
        if let Some(cursor) = runs
            .finish(
                &[],
                0,
                &mut StepWork::default(),
                1,
                &mut GrowthGate::default(),
                memory.clone(),
            )
            .unwrap()
        {
            return cursor;
        }
    }
}

fn take(
    cursor: &mut SortedCursor,
    control: &RuntimeKernelControl,
    creation: &SortCreation<'_>,
    cap: u32,
) -> Vec<Vec<i32>> {
    let mut page = PageGather::default();
    let mut result = Vec::new();
    for _ in 0..1024 {
        let next = cursor
            .read(&mut page, control, &mut StepWork::default(), pages(cap))
            .unwrap();
        if matches!(next, Read::Yield) {
            continue;
        }
        if !page.is_empty() {
            let chunk = page.finish(creation, control).unwrap();
            result.push(
                chunk.columns()[0]
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .to_vec(),
            );
        }
        if matches!(next, Read::End) {
            return result;
        }
    }
    panic!("finite cursor failed to drain")
}

#[test]
fn empty_and_disjoint_segments_outlive_builders_and_release_on_confirmation() {
    let mut empty = complete(Runs::default(), None);
    let control = control();
    let a = input(&[2, 5, 1]);
    let b = input(&[4]);
    let schema = a.chunk_schema_ref();
    let creation = SortCreation::new(control.construction_factory().unwrap(), &schema);
    assert!(take(&mut empty, &control, &creation, 1).is_empty());
    for cap in [1, 2, 4] {
        let mut runs = Runs::default();
        feed(&mut runs, &a, pages(3));
        feed(&mut runs, &b, pages(3));
        let mut cursor = complete(runs, None);
        let Storage::Runs { sources, merge } = &mut cursor.storage else {
            unreachable!()
        };
        let winner = MergePoll::Winner {
            source: 0,
            start: 0,
            count: 2,
        };
        assert_eq!(merge.poll(sources, &mut StepWork::default(), 100), winner);
        merge.accept(0);
        assert_eq!(merge.poll(sources, &mut StepWork::default(), 1), winner);
        merge.accept(1);
        assert_eq!(
            merge.poll(sources, &mut StepWork::default(), 1),
            MergePoll::Winner {
                source: 0,
                start: 1,
                count: 1
            }
        );
        let actual = take(&mut cursor, &control, &creation, cap);
        assert_eq!(actual, [2, 4, 5].chunks(cap as usize).collect::<Vec<_>>());
        assert_eq!(Arc::strong_count(&a), 1);
        assert_eq!(Arc::strong_count(&b), 1);
    }
}

#[test]
fn pending_candidate_survives_page_cut_and_offset_is_applied_once() {
    let control = control();
    let source = input(&[2, 5, 1, 4]);
    let schema = source.chunk_schema_ref();
    let creation = SortCreation::new(control.construction_factory().unwrap(), &schema);
    use PartitionRank::*;
    for (rank, offset) in [(RowNumber, 1), (RowNumber, 0), (Rank, 0), (DenseRank, 0)] {
        let mut rows = Candidates::new(rank, 4);
        for (row, value) in [2, 5, 1, 4].into_iter().enumerate() {
            let mut encoded = super::super::segment::Encoded {
                partition: vec![1],
                order: vec![value],
            };
            assert!(
                rows.insert(
                    &source,
                    row,
                    &mut encoded,
                    &mut StepWork::default(),
                    100,
                    &mut GrowthGate::default()
                )
                .unwrap()
            );
        }
        assert!(
            rows.finish_batch(
                &source,
                &creation,
                &control,
                &mut StepWork::default(),
                100,
                &mut GrowthGate::default()
            )
            .unwrap()
        );
        let mut cursor = SortedCursor::top(rows, offset, None);
        let actual = take(&mut cursor, &control, &creation, 1);
        assert_eq!(
            actual.into_iter().flatten().collect::<Vec<_>>(),
            [1, 2, 4, 5][offset..]
        );
        assert_eq!(Arc::strong_count(&source), 1);
    }
}

#[test]
fn handoff_keeps_the_same_key_buffers_and_one_sort_consumer() {
    use novarocks_memory::MemoryConsumer;
    let pressure = crate::exec::pipeline::PressureTask::new(64 << 20);
    let stage = pressure.task.open_child("SortOperator").unwrap();
    let source = input(&[2, 5, 1]);
    let query = pressure.task.query();
    let mut runs = stage
        .run(|| {
            let mut runs = Runs::default();
            feed(&mut runs, &source, pages(3));
            assert!(
                runs.seal(&mut StepWork::default(), 100, &mut GrowthGate::default())
                    .unwrap()
            );
            runs
        })
        .unwrap();
    let before = runs.sealed.0[0].as_ref().unwrap().key(0).1.as_ptr();
    let used = || {
        query
            .top_consumers()
            .into_iter()
            .filter(|e| e.consumer == MemoryConsumer::Named("SortOperator"))
            .map(|e| e.bytes)
            .sum::<u64>()
    };
    assert!(used() > 0);
    let retained = used();
    let cursor = stage
        .run(|| complete(mem::take(&mut runs), Some(stage.clone())))
        .unwrap();
    drop(runs);
    let Storage::Runs { sources, .. } = &cursor.storage else {
        unreachable!()
    };
    assert_eq!(sources.0[0].as_ref().unwrap().key(0).1.as_ptr(), before);
    assert!(used() > 0 && used() <= retained);
    assert_eq!(Arc::strong_count(&source), 4);
    drop(cursor);
    assert_eq!(Arc::strong_count(&source), 1);
    assert_eq!(used(), 0);
    pressure.runtime.shutdown_driver_execution().unwrap();
}

#[test]
fn arrival_order_and_segment_boundaries_are_independent_of_payload_and_batch_width() {
    use arrow::array::StringArray;
    let keys = [4, 1, 2, 1, 3];
    let control = control();
    for width in [0, 600 * 1024] {
        let payload = "a".repeat(width);
        let original = typed_fixture::columns(
            &["id", "payload"],
            &[SlotId::new(1), SlotId::new(2)],
            &[
                FunctionValueType::new(DataType::Int32, false),
                FunctionValueType::new(DataType::Utf8, false),
            ],
            vec![
                Arc::new(Int32Array::from_iter_values(0..5)),
                Arc::new(StringArray::from(vec![payload.as_str(); 5])),
            ],
            5,
        );
        let schema = original.chunk_schema_ref();
        let creation = SortCreation::new(control.construction_factory().unwrap(), &schema);
        for batches in [&[2, 0, 2, 1][..], &[5], &[1, 1, 1, 1, 1]] {
            for cap in [1, 2, 5] {
                let mut runs = Runs::default();
                let mut start = 0;
                for &n in batches {
                    let source = Arc::new(creation.slice(&original, start, n).unwrap());
                    let mut encoder = Encoder::default();
                    for &key in &keys[start..start + n] {
                        encoder.key.order.push(key);
                        while !runs
                            .append(
                                &source,
                                &encoder,
                                &mut StepWork::default(),
                                pages(cap),
                                &mut GrowthGate::default(),
                            )
                            .unwrap()
                        {}
                        encoder.advance();
                    }
                    start += n;
                }
                let mut cursor = complete(runs, None);
                let Storage::Runs { sources, .. } = &cursor.storage else {
                    unreachable!()
                };
                assert_eq!(
                    sources
                        .0
                        .iter()
                        .flatten()
                        .map(Segment::len)
                        .collect::<Vec<_>>(),
                    keys.chunks(cap as usize)
                        .map(<[_]>::len)
                        .collect::<Vec<_>>()
                );
                let expected = if width == 0 {
                    vec![vec![1, 3, 2], vec![4, 0]]
                } else {
                    vec![vec![1], vec![3], vec![2], vec![4], vec![0]]
                };
                assert_eq!(take(&mut cursor, &control, &creation, 3), expected);
            }
        }
    }
}
