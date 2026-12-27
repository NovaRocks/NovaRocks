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

//! Stable candidates across independently admitted batches.
use super::super::{
    aggregate_fixture,
    family_fixture::{self, cell, compile, int64, int64_rows, package, values},
    sort_tests::{
        A_ASC_NULLS_FIRST, A_ASC_NULLS_LAST, A_DESC_NULLS_FIRST, Key, Shape, compare, oracle,
        program, sort_expr,
    },
};
use crate::exec::chunk::{Chunk, ChunkSchema};
use crate::exec::operators::compiled_sort::SortOperatorFactory;
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::exec::pipeline::{
    driver_step::WorkPages,
    operator::ExitReason,
    operator_exit::test_support::{ExitProbe, exit_now},
    step::NextStep,
    test_driver::TestDriver,
};
use crate::runtime::runtime_state::{RuntimeErrorState, RuntimeState};
use arrow::array::Int64Array;
use arrow::record_batch::RecordBatch;
use novarocks_connector_api::connector::{ENGINE_OUTPUT_POLICY, ScanOutputPolicy};
use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_local_program::{LocalProgram, ProgramNodeId};
use novarocks_physical_plan::{ConstantPools, FragmentId, NodeId, SortMode, TopNPhase};
use novarocks_scalar_types::EvaluationDemand;
use std::{cmp::Ordering, num::NonZeroU32, sync::Arc};

fn small_pages() -> WorkPages {
    WorkPages::new(ScanOutputPolicy {
        max_rows: NonZeroU32::new(2).unwrap(),
        ..ENGINE_OUTPUT_POLICY
    })
}
#[test]
fn compiled_topn_pruning_keeps_exactly_the_rows_a_full_sort_would() {
    let keys = [A_DESC_NULLS_FIRST];
    let (limit, offset) = (3, 1);
    let program = program(
        &keys,
        Shape::TopN {
            limit: limit as u64,
            offset: offset as u64,
        },
    );
    let factory = SortOperatorFactory::try_new(
        Arc::clone(&program),
        ProgramNodeId::new(1),
        Arc::new(RuntimeErrorState::default()),
    )
    .unwrap();
    let mut operator = factory.create(1, 0);
    let tracker = crate::runtime::layout_probe::LayoutProbe::new("original TopN construction");
    tracker.reject_above(64 * 1024 * 1024);

    operator.set_construction_factory(aggregate_fixture::runtime_construction_factory(
        tracker,
        Arc::new(RuntimeErrorState::default()),
    ));
    operator.prepare().unwrap();
    let state = RuntimeState::default();
    let mut processor =
        TestDriver::with_pages(operator.as_mut(), state.error_state(), small_pages());
    let layout = program.graph().nodes()[0].output_layout();
    let schema = ChunkSchema::from_compiled_layout(layout).unwrap();
    // Twelve rows in four chunks; ties on `a` resolve by arrival (`b`).
    let input = [
        (Some(5), 1),
        (Some(9), 2),
        (None, 3),
        (Some(9), 4),
        (Some(1), 5),
        (Some(7), 6),
        (None, 7),
        (Some(9), 8),
        (Some(8), 9),
        (Some(5), 10),
        (Some(2), 11),
        (Some(9), 12),
    ];
    for part in input.chunks(3) {
        let batch = RecordBatch::try_new(
            layout.schema().clone(),
            vec![
                Arc::new(Int64Array::from(
                    part.iter().map(|row| row.0).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    part.iter().map(|row| row.1).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap();
        let chunk = Chunk::try_new_with_chunk_schema(batch, Arc::clone(&schema)).unwrap();
        processor.input_without_output(chunk).unwrap();
    }
    processor.signal_eos().unwrap();
    let mut chunks = Vec::new();
    while let Some(chunk) = processor
        .advance_to_boundary()
        .map(|step| step.output)
        .unwrap()
    {
        chunks.push(chunk);
    }
    assert!(matches!(processor.next(), NextStep::Finished));
    assert_eq!(
        int64_rows(&chunks),
        oracle(&input, &keys, Some(limit), offset)
    );
    assert_eq!(
        int64_rows(&chunks),
        [
            vec![None, Some(7)],
            vec![Some(9), Some(2)],
            vec![Some(9), Some(4)]
        ]
    );
}

type PartitionRow = (Option<i64>, Option<i64>, i64);

fn partition_program(
    rows: &[PartitionRow],
    kind: novarocks_physical_plan::PartitionTopNType,
    limit: u64,
    order: Option<Key>,
) -> Arc<LocalProgram> {
    let fixture_sources = crate::exec::operators::family_fixture::constant_sources::Sources::new();
    let mut builder =
        crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
            FragmentId::new(35),
            &fixture_sources,
        );
    let source = NodeId::new(0);
    let sort = NodeId::new(1);
    let cells = rows
        .iter()
        .map(|(g, s, id)| vec![cell(*g), cell(*s), cell(Some(*id))])
        .collect::<Vec<_>>();
    let columns = values(
        &mut builder,
        source,
        &[int64(true), int64(true), int64(false)],
        &cells,
    );
    let mut key_root = |column: usize| {
        let unit = builder.unit(sort).unwrap();
        let definition = unit
            .add(None, int64(true), ExprKind::input(columns[column]))
            .unwrap();
        unit.root(definition, EvaluationDemand::Value, RootScope::Port(0))
            .unwrap()
    };
    let partition = key_root(0);
    let order_by = order
        .map(|key| sort_expr(key_root(1), key))
        .into_iter()
        .collect::<Box<[_]>>();
    builder
        .add_sort(
            sort,
            source,
            order_by,
            SortMode::PartitionTopN {
                partition_by: Box::from([sort_expr(
                    partition,
                    Key {
                        column: 0,
                        ascending: true,
                        nulls_first: true,
                    },
                )]),
                limit,
                kind,
            },
        )
        .unwrap();
    compile(package(builder, sort, ConstantPools::empty(), 1), 1)
}

/// Count all strictly preceding rows/values in the complete input, then use
/// an independent stable Rust sort. No pruning or incremental rank state.
fn partition_oracle(
    rows: &[PartitionRow],
    kind: novarocks_physical_plan::PartitionTopNType,
    limit: usize,
    order: Option<Key>,
) -> Vec<Vec<Option<i64>>> {
    let cmp = |a, b| order.map_or(Ordering::Equal, |key| compare(a, b, key));
    let mut sorted = rows.iter().copied().enumerate().collect::<Vec<_>>();
    sorted.sort_by(|(_, a), (_, b)| a.0.cmp(&b.0).then_with(|| cmp(a.1, b.1)));
    sorted
        .into_iter()
        .filter(|(arrival, row)| {
            let ahead = rows
                .iter()
                .filter(|other| other.0 == row.0 && cmp(other.1, row.1) == Ordering::Less)
                .count();
            let rank = match kind {
                novarocks_physical_plan::PartitionTopNType::RowNumber => {
                    1 + ahead
                        + rows[..*arrival]
                            .iter()
                            .filter(|other| {
                                other.0 == row.0 && cmp(other.1, row.1) == Ordering::Equal
                            })
                            .count()
                }
                novarocks_physical_plan::PartitionTopNType::Rank => 1 + ahead,
                novarocks_physical_plan::PartitionTopNType::DenseRank => {
                    1 + rows
                        .iter()
                        .filter(|other| other.0 == row.0 && cmp(other.1, row.1) == Ordering::Less)
                        .map(|other| other.1)
                        .collect::<std::collections::BTreeSet<_>>()
                        .len()
                }
            };
            rank <= limit
        })
        .map(|(_, row)| vec![row.0, row.1, Some(row.2)])
        .collect()
}

fn partition_batches(
    program: &Arc<LocalProgram>,
    rows: &[PartitionRow],
    sizes: impl IntoIterator<Item = usize>,
) -> Vec<Vec<Option<i64>>> {
    let state = RuntimeState::default();
    let factory = SortOperatorFactory::try_new(
        Arc::clone(program),
        ProgramNodeId::new(1),
        state.error_state(),
    )
    .unwrap();
    let mut operator = factory.create(1, 0);
    let tracker = crate::runtime::layout_probe::LayoutProbe::new("partition TopN construction");
    tracker.reject_above(64 * 1024 * 1024);

    operator.set_construction_factory(aggregate_fixture::runtime_construction_factory(
        tracker,
        state.error_state(),
    ));
    operator.prepare().unwrap();
    operator.bind_runtime_state(&state).unwrap();
    let layout = program.graph().nodes()[0].output_layout();
    let schema = ChunkSchema::from_compiled_layout(layout).unwrap();
    let mut processor =
        TestDriver::with_pages(operator.as_mut(), state.error_state(), small_pages());
    let mut start = 0;
    for size in sizes {
        if start == rows.len() {
            break;
        }
        let end = (start + size).min(rows.len());
        let part = &rows[start..end];
        let batch = RecordBatch::try_new(
            layout.schema().clone(),
            vec![
                Arc::new(Int64Array::from(
                    part.iter().map(|row| row.0).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    part.iter().map(|row| row.1).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    part.iter().map(|row| row.2).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap();
        processor
            .input_without_output(
                Chunk::try_new_with_chunk_schema(batch, Arc::clone(&schema)).unwrap(),
            )
            .unwrap();
        start = end;
    }
    assert_eq!(start, rows.len());
    processor.signal_eos().unwrap();
    let mut chunks = Vec::new();
    while let Some(chunk) = processor.advance_to_boundary().unwrap().output {
        chunks.push(chunk);
    }
    assert!(matches!(processor.next(), NextStep::Finished));
    int64_rows(&chunks)
}

#[test]
fn compiled_partition_topn_matches_rank_definitions_across_batches_and_pruning() {
    use novarocks_physical_plan::PartitionTopNType::{DenseRank, Rank, RowNumber};
    let mut seed = 0x7654_3210_1357_2468_u64;
    let rows = (0..96)
        .map(|index| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let group = match (seed >> 32) % 5 {
                0 => None,
                g => Some(g as i64),
            };
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let score = match (seed >> 32) % 5 {
                0 => None,
                s => Some(s as i64 * 10),
            };
            (group, score, i64::from(index) + 1)
        })
        .collect::<Vec<_>>();
    for kind in [RowNumber, Rank, DenseRank] {
        for order in [
            None,
            Some(Key {
                column: 1,
                ascending: true,
                nulls_first: true,
            }),
            Some(Key {
                column: 1,
                ascending: false,
                nulls_first: false,
            }),
        ] {
            for limit in [1, 2, 200] {
                let program = partition_program(&rows, kind, limit as u64, order);
                let expected = partition_oracle(&rows, kind, limit, order);
                for split in [1, 0x1122_3344, 0xffff_eeee] {
                    assert_eq!(
                        partition_batches(&program, &rows, random_batch_sizes(split)),
                        expected,
                        "kind={kind:?} limit={limit} split={split}"
                    );
                }
            }
        }
    }
}

fn random_batch_sizes(mut seed: u64) -> impl Iterator<Item = usize> {
    std::iter::from_fn(move || {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        Some(1 + ((seed >> 32) as usize % 11))
    })
}

#[test]
fn compiled_partition_topn_keeps_late_peers_after_several_prunes() {
    use novarocks_physical_plan::PartitionTopNType::{DenseRank, Rank, RowNumber};
    let scores = [
        8, 9, 2, 3, 4, 5, 6, 7, 1, 1, 1, 4, 4, 4, 0, 0, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10,
        10, 0, 0,
    ];
    let rows = scores
        .into_iter()
        .enumerate()
        .map(|(i, score)| (Some(1), Some(score), i as i64 + 1))
        .collect::<Vec<_>>();
    let order = Some(Key {
        column: 1,
        ascending: true,
        nulls_first: true,
    });
    for kind in [RowNumber, Rank, DenseRank] {
        let program = partition_program(&rows, kind, 2, order);
        let actual = partition_batches(&program, &rows, [2, 6, 6, 14, 2]);
        assert_eq!(actual, partition_oracle(&rows, kind, 2, order));
        let ids = actual.iter().map(|row| row[2].unwrap()).collect::<Vec<_>>();
        assert_eq!(
            ids,
            match kind {
                RowNumber => vec![15, 16],
                Rank => vec![15, 16, 29, 30],
                DenseRank => vec![15, 16, 29, 30, 9, 10, 11],
            }
        );
    }
}

#[test]
fn compiled_partition_topn_preserves_refusal_and_releases_retained_input_on_exit() {
    use crate::runtime::task::ExecutionFailure;
    use novarocks_failure_types::{FailureClass, FailureProjection};
    use novarocks_functions::KernelFailure;
    use novarocks_physical_plan::PartitionTopNType::DenseRank;
    let rows = [
        (Some(1), Some(3), 1),
        (Some(1), Some(2), 2),
        (Some(1), Some(1), 3),
    ];
    for cancel in [false, true] {
        let program = partition_program(&rows, DenseRank, 2, Some(A_ASC_NULLS_FIRST));
        let input_tracker =
            crate::runtime::layout_probe::LayoutProbe::new("partition input metadata");
        let chunk = family_fixture::paid_input(&program, &input_tracker);
        let tracker =
            crate::runtime::layout_probe::LayoutProbe::new("partition refusal construction");
        let state = RuntimeState::default();
        let factory =
            SortOperatorFactory::try_new(program, ProgramNodeId::new(1), state.error_state())
                .unwrap();
        let mut operator = factory.create(1, 0);

        operator.set_construction_factory(aggregate_fixture::runtime_construction_factory(
            tracker.clone(),
            state.error_state(),
        ));
        operator.prepare().unwrap();
        operator.bind_runtime_state(&state).unwrap();
        let mut driver =
            TestDriver::with_pages(operator.as_mut(), state.error_state(), small_pages());
        driver.input_without_output(chunk).unwrap();
        let original = if cancel {
            let original = ExecutionFailure::from(KernelFailure::Cancelled);
            state.error_state().set_error(original.clone());
            Some(original)
        } else {
            tracker.reject_above(tracker.current());
            None
        };
        // Cancellation can be observed by either protocol entry; neither is
        // evidence that retained construction has already exited.
        let failure = match driver.signal_eos() {
            Err(failure) => failure,
            Ok(()) => driver.advance_to_boundary().unwrap_err(),
        };
        assert_eq!(
            failure.failure_fact().class(),
            if cancel {
                FailureClass::Control
            } else {
                FailureClass::Resource
            }
        );
        if let Some(original) = original {
            assert_eq!(failure, original);
        }
        assert_eq!(
            driver.advance_to_boundary().unwrap_err(),
            failure,
            "the first refusal remains authoritative"
        );
        drop(driver);
        // The failed driver already began this exit.
        assert_eq!(
            ExitProbe::new().poll(operator.as_mut()),
            std::task::Poll::Ready(Ok(()))
        );
        assert_eq!(
            input_tracker.current(),
            0,
            "input metadata exits with actual retained runs"
        );
        drop(operator);
        assert_eq!(
            tracker.current(),
            0,
            "construction responsibility ends after actual operator exit"
        );
    }
}

#[test]
fn compiled_topn_prunes_real_view_runs_and_compacts_the_final_offset() {
    use arrow::array::{Array, ArrayRef, StringViewArray, StringViewBuilder};
    use arrow::buffer::Buffer;
    use arrow::datatypes::DataType;
    use novarocks_scalar_types::FunctionValueType;

    let fixture_sources = crate::exec::operators::family_fixture::constant_sources::Sources::new();
    let mut builder =
        crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
            FragmentId::new(83),
            &fixture_sources,
        );
    let source = NodeId::new(0);
    let sort = NodeId::new(1);
    let mut types = vec![int64(false)];
    types.extend(std::iter::repeat_n(
        FunctionValueType::new(DataType::Utf8View, true),
        4,
    ));
    let mut fixture_row = vec![cell(Some(0))];
    fixture_row
        .extend((0..4).map(|_| crate::exec::operators::family_fixture::constant_sources::null()));
    let columns = values(&mut builder, source, &types, &[fixture_row]);
    let expr = builder
        .unit(sort)
        .unwrap()
        .add(None, int64(false), ExprKind::input(columns[0]))
        .unwrap();
    let key = builder
        .unit(sort)
        .unwrap()
        .root(expr, EvaluationDemand::Value, RootScope::Port(0))
        .unwrap();
    builder
        .add_top_n(
            sort,
            source,
            Box::new([sort_expr(key, A_ASC_NULLS_LAST)]),
            1,
            1,
            TopNPhase::Single,
        )
        .unwrap();
    let program = compile(package(builder, sort, ConstantPools::empty(), 1), 1);
    let declaration = program.graph().nodes()[0].output_layout();
    let schema = ChunkSchema::from_compiled_layout(declaration).unwrap();

    for cycles in [1i64, 8, 32] {
        let tracker = crate::runtime::layout_probe::LayoutProbe::new("TopN selected view custody");
        tracker.reject_above(64 * 1024 * 1024);
        let state = RuntimeState::default();
        let factory = SortOperatorFactory::try_new(
            Arc::clone(&program),
            ProgramNodeId::new(1),
            state.error_state(),
        )
        .unwrap();
        let mut operator = factory.create(1, 0);

        operator.set_construction_factory(aggregate_fixture::runtime_construction_factory(
            tracker.clone(),
            state.error_state(),
        ));
        operator.prepare().unwrap();
        operator.bind_runtime_state(&state).unwrap();
        let mut driver =
            TestDriver::with_pages(operator.as_mut(), state.error_state(), small_pages());
        let mut admitted = Vec::new();
        let mut external = None;
        for cycle in 0..cycles {
            let mut bytes = vec![b'x'; 65_536];
            bytes[2048..3072].fill(b'a' + (cycle % 26) as u8);
            bytes[3072..4096].fill(b'A' + (cycle % 26) as u8);
            let owner = Arc::new(bytes);
            let weak = Arc::downgrade(&owner);
            if cycle == 0 {
                external = Some(owner.clone());
            }
            let pointer = std::ptr::NonNull::new(owner.as_ptr().cast_mut()).unwrap();
            // SAFETY: the immutable source owner keeps its pointer and extent
            // alive for the entire Arrow Buffer lifetime.
            let region = unsafe { Buffer::from_custom_allocation(pointer, owner.len(), owner) };
            let mut builder = StringViewBuilder::new();
            let region = builder.append_block(region);
            for offset in [2048, 3072, 8192] {
                builder.try_append_view(region, offset, 1024).unwrap();
            }
            let view = Arc::new(builder.finish()) as ArrayRef;
            let rows = vec![-cycle * 4, -cycle * 4 + 1, cycle * 4 + 32];
            let mut columns = vec![Arc::new(Int64Array::from(rows)) as ArrayRef];
            columns.extend(std::iter::repeat_n(view, 4));
            let batch = RecordBatch::try_new(declaration.schema().clone(), columns).unwrap();
            let chunk = Chunk::try_new_with_chunk_schema(batch, Arc::clone(&schema)).unwrap();
            driver.input_without_output(chunk).unwrap();
            if cycle == 0 {
                assert!(weak.upgrade().is_some());
                drop(external.take());
            }
            assert!(
                weak.upgrade().is_none(),
                "cycle {cycle} kept a retired source"
            );
            admitted.push(tracker.current());
        }
        assert!(
            admitted.iter().all(|used| *used <= admitted[0] * 2),
            "{admitted:?}"
        );
        driver.signal_eos().unwrap();
        let output = driver.advance_to_boundary().unwrap().output.unwrap();
        assert_eq!(output.len(), 1);
        let ids = output.columns()[0]
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids.value(0), -(cycles - 1) * 4 + 1);
        let label = ((b'A' + ((cycles - 1) % 26) as u8) as char)
            .to_string()
            .repeat(1024);
        let views = output.columns()[1..]
            .iter()
            .map(|array| array.as_any().downcast_ref::<StringViewArray>().unwrap())
            .collect::<Vec<_>>();
        let first = &views[0].data_buffers()[0];
        assert_eq!(first.len(), 1024);
        for view in views {
            assert_eq!(view.value(0), label);
            assert_eq!(view.data_buffers().len(), 1);
            assert_eq!(view.data_buffers()[0].data_ptr(), first.data_ptr());
        }
        let last_body = first.clone();
        drop(output);
        drop(driver);
        exit_now(operator.as_mut(), ExitReason::Finished).unwrap();
        drop(operator);
        assert!(
            tracker.current() > 0,
            "the last body alias owns its actual stock"
        );
        assert_eq!(last_body.as_slice(), label.as_bytes());
        drop(last_body);
        assert_eq!(tracker.current(), 0);
    }
}

#[test]
fn rank_boundary_distinguishes_rows_and_whole_peers() {
    use novarocks_physical_plan::PartitionTopNType::{DenseRank, Rank, RowNumber};
    let input = [3, 3, 2, 1, 2, 1]
        .into_iter()
        .enumerate()
        .map(|(i, v)| (Some(1), Some(v), i as i64))
        .collect::<Vec<_>>();
    let order = Some(A_ASC_NULLS_FIRST);
    for (n, kind, positions) in [
        (6, RowNumber, vec![3, 5]),
        (6, Rank, vec![3, 5]),
        (6, DenseRank, vec![3, 5, 2, 4]),
        (5, RowNumber, vec![3, 2]),
        (5, Rank, vec![3, 2, 4]),
    ] {
        let rows = &input[..n];
        let program = partition_program(rows, kind, 2, order);
        let actual = partition_batches(&program, rows, std::iter::repeat(1));
        assert_eq!(
            actual.iter().map(|row| row[2].unwrap()).collect::<Vec<_>>(),
            positions
        );
    }
}
