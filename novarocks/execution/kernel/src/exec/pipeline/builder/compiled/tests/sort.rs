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

//! Observe private sort admission, page handoffs and resource ownership
//! across independently admitted batches, work yields and early exit.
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
    operator::{ExitReason, Operator},
    operator_exit::test_support::{ExitProbe, exit_now},
    step::NextStep,
    test_driver::TestDriver,
};
use crate::runtime::layout_probe::LayoutProbe;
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
    pages(2)
}

fn pages(rows: u32) -> WorkPages {
    WorkPages::new(ScanOutputPolicy {
        max_rows: NonZeroU32::new(rows).unwrap(),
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
    partition_program_at_width(rows, kind, limit, order, 1)
}

fn partition_program_at_width(
    rows: &[PartitionRow],
    kind: novarocks_physical_plan::PartitionTopNType,
    limit: u64,
    order: Option<Key>,
    dop: u32,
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
    compile(
        package(builder, sort, ConstantPools::empty(), dop),
        dop as usize,
    )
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
    let mut processor =
        TestDriver::with_pages(operator.as_mut(), state.error_state(), small_pages());
    let mut start = 0;
    for size in sizes {
        if start == rows.len() {
            break;
        }
        let end = (start + size).min(rows.len());
        processor
            .input_without_output(partition_chunk(program, &rows[start..end]))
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

fn partition_chunk(program: &LocalProgram, rows: &[PartitionRow]) -> Chunk {
    let layout = program.graph().nodes()[0].output_layout();
    let schema = ChunkSchema::from_compiled_layout(layout).unwrap();
    let batch = RecordBatch::try_new(
        layout.schema().clone(),
        vec![
            Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.0))),
            Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.1))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
        ],
    )
    .unwrap();
    Chunk::try_new_with_chunk_schema(batch, schema).unwrap()
}

const PREFIX_ROWS: [PartitionRow; 3] = [
    (Some(1), Some(2), 0),
    (Some(1), Some(1), 1),
    (Some(2), Some(1), 2),
];

/// Declare an actual ordered input through the compiler, then drive just
/// its consumer so a test can pause between the boundary row and EOF.
fn analytic_program(known: usize, partition: usize, total: usize) -> Arc<LocalProgram> {
    use crate::exec::operators::family_fixture::constant_sources::{FragmentBuilder, Sources};
    let sources = Sources::new();
    let mut builder = FragmentBuilder::new(FragmentId::new(37), &sources);
    let source = NodeId::new(0);
    let ordered = NodeId::new(1);
    let sort = NodeId::new(2);
    let types = [int64(true), int64(true), int64(false)];
    let rows = PREFIX_ROWS.map(|(a, b, c)| vec![cell(a), cell(b), cell(Some(c))]);
    let columns = values(&mut builder, source, &types, &rows);
    for (node, len) in [(ordered, known.max(1)), (sort, total)] {
        let mut keys = (0..len)
            .map(|i| {
                let unit = builder.unit(node).unwrap();
                let expr = unit
                    .add(None, types[i].clone(), ExprKind::input(columns[i]))
                    .unwrap();
                let root = unit
                    .root(expr, EvaluationDemand::Value, RootScope::Port(0))
                    .unwrap();
                sort_expr(root, A_ASC_NULLS_FIRST)
            })
            .collect::<Vec<_>>();
        if node == ordered {
            builder
                .add_sort(ordered, source, keys.into(), SortMode::Global)
                .unwrap();
        } else {
            let order_by = keys.split_off(partition);
            builder
                .add_sort(
                    sort,
                    ordered,
                    order_by.into(),
                    SortMode::Analytic {
                        partition_by: keys.into(),
                        known_prefix: known as u32,
                    },
                )
                .unwrap();
        }
    }
    compile(package(builder, sort, ConstantPools::empty(), 1), 1)
}

fn analytic_operator(
    program: &Arc<LocalProgram>,
    state: &RuntimeState,
    tracker: &Arc<LayoutProbe>,
    prompt: bool,
) -> Box<dyn Operator> {
    let factory =
        SortOperatorFactory::try_new(program.clone(), ProgramNodeId::new(2), state.error_state())
            .unwrap()
            .with_prompt(prompt);
    let mut operator = factory.create(1, 0);
    operator.set_construction_factory(aggregate_fixture::runtime_construction_factory(
        tracker.clone(),
        state.error_state(),
    ));
    operator.prepare().unwrap();
    operator.bind_runtime_state(state).unwrap();
    operator
}

fn row_ids(chunks: &[Chunk]) -> Vec<i64> {
    int64_rows(chunks).iter().map(|r| r[2].unwrap()).collect()
}

#[test]
fn incremental_sort_an_empty_lane_finishes_without_publishing() {
    let program = analytic_program(1, 1, 2);
    let state = RuntimeState::default();
    let mut operator = analytic_operator(&program, &state, &LayoutProbe::new("empty sort"), true);
    let mut driver = TestDriver::with_pages(operator.as_mut(), state.error_state(), small_pages());
    driver.signal_eos().unwrap();
    assert!(driver.collect_until_finished().unwrap().is_empty());
    assert!(matches!(driver.next(), NextStep::Finished));
}

#[test]
fn incremental_sort_only_publishes_closed_ranges_early_under_finite_demand() {
    for (known, prompt, early) in [(1, true, true), (1, false, false), (0, true, false)] {
        let program = analytic_program(known, 1, 2);
        for split in [false, true] {
            let state = RuntimeState::default();
            let tracker = LayoutProbe::new("analytic sort");
            let mut operator = analytic_operator(&program, &state, &tracker, prompt);
            let mut driver =
                TestDriver::with_pages(operator.as_mut(), state.error_state(), pages(4));
            let start = if split {
                for row in &PREFIX_ROWS[..2] {
                    driver
                        .input_without_output(partition_chunk(&program, std::slice::from_ref(row)))
                        .unwrap();
                }
                2
            } else {
                0
            };
            let first = driver
                .input_and_collect(partition_chunk(&program, &PREFIX_ROWS[start..]))
                .unwrap();
            assert!(matches!(driver.next(), NextStep::NeedInput));
            if early {
                assert_eq!(first.len(), 1);
                assert_eq!(row_ids(&first), [1, 0]);
            } else {
                assert!(first.is_empty());
            }
            driver.signal_eos().unwrap();
            let tail = driver.collect_until_finished().unwrap();
            assert_eq!(tail.len(), 1);
            assert_eq!(row_ids(&tail), if early { vec![2] } else { vec![1, 0, 2] });
            assert!(driver.drive().unwrap().output.is_none());
        }
    }
}

#[test]
fn incremental_sort_spans_partition_keys_and_can_stop_within_order_keys() {
    // One range spans several SQL partitions. Equal suffixes keep arrival
    // order even across runs, and a NULL suffix precedes the other values.
    let rows = [
        (None, Some(2), 4),
        (None, Some(1), 3),
        (None, None, 5),
        (None, Some(1), 1),
        (None, None, 2),
        (None, Some(2), 0),
        (Some(1), Some(1), 6),
    ];
    let program = analytic_program(1, 2, 2);
    let state = RuntimeState::default();
    let mut operator = analytic_operator(
        &program,
        &state,
        &LayoutProbe::new("partial partition"),
        false,
    );
    let mut driver = TestDriver::with_pages(operator.as_mut(), state.error_state(), small_pages());
    for part in rows[..6].chunks(3) {
        driver
            .input_without_output(partition_chunk(&program, part))
            .unwrap();
    }
    let first = driver
        .input_and_collect(partition_chunk(&program, &rows[6..]))
        .unwrap();
    assert_eq!(first.len(), 3);
    assert_eq!(row_ids(&first), [5, 2, 3, 1, 4, 0]);
    driver.signal_eos().unwrap();
    assert_eq!(row_ids(&driver.collect_until_finished().unwrap()), [6]);

    // Now several ranges belong to the same SQL partition.
    let rows = [
        (Some(1), Some(1), 3),
        (Some(1), Some(1), 1),
        (Some(1), Some(2), 2),
        (Some(1), Some(2), 0),
        (Some(1), Some(3), 4),
    ];
    let program = analytic_program(2, 1, 3);
    let mut operator =
        analytic_operator(&program, &state, &LayoutProbe::new("partial order"), true);
    let mut driver = TestDriver::with_pages(operator.as_mut(), state.error_state(), pages(4));
    let first = driver
        .input_and_collect(partition_chunk(&program, &rows))
        .unwrap();
    assert_eq!(first.iter().map(Chunk::len).collect::<Vec<_>>(), [2, 2]);
    assert_eq!(row_ids(&first), [1, 3, 0, 2]);
    driver.signal_eos().unwrap();
    assert_eq!(row_ids(&driver.collect_until_finished().unwrap()), [4]);
}

#[test]
fn incremental_sort_packs_singletons_across_yields_and_defers_another_batch() {
    use crate::exec::pipeline::{
        input::RawInput,
        step::{AdmissionNext, InputResult},
    };
    let program = analytic_program(1, 1, 2);
    let state = RuntimeState::default();
    let policy = pages(4);
    let mut operator = analytic_operator(
        &program,
        &state,
        &LayoutProbe::new("singleton ranges"),
        false,
    );
    let mut driver = TestDriver::with_pages(operator.as_mut(), state.error_state(), policy);
    let rows = (0..131).map(|i| (Some(i), Some(-i), i)).collect::<Vec<_>>();
    driver
        .accept_without_output(partition_chunk(&program, &rows))
        .unwrap();
    let first = driver.drive().unwrap();
    assert!(first.output.is_none() && matches!(first.next, NextStep::Runnable));
    let mut committed = first.committed_rows;
    let mut output = Vec::new();
    for _ in 0..100_000 {
        let step = driver.drive().unwrap();
        committed += step.committed_rows;
        if let Some(chunk) = step.output {
            if output.is_empty() {
                let next = partition_chunk(&program, &[(Some(131), Some(0), 131)]);
                assert!(matches!(
                    driver.try_push(RawInput::for_test(next)),
                    InputResult::Deferred {
                        next: AdmissionNext::ResumeExisting,
                        ..
                    }
                ));
            }
            output.push(chunk);
        }
        if matches!(step.next, NextStep::NeedInput) {
            break;
        }
        assert!(matches!(step.next, NextStep::Runnable));
    }
    assert!(matches!(driver.next(), NextStep::NeedInput));
    assert_eq!(committed, rows.len() as u64);
    assert_eq!(output.len(), (rows.len() - 1) / policy.rows());
    assert!(output.iter().all(|c| c.len() == policy.rows()));
    driver.signal_eos().unwrap();
    output.extend(driver.collect_until_finished().unwrap());
    assert_eq!(output.len(), rows.len().div_ceil(policy.rows()));
    assert_eq!(row_ids(&output), (0..131).collect::<Vec<_>>());
}

#[test]
fn incremental_sort_releases_a_partial_page_and_tail_on_withdrawal_or_failure() {
    use crate::runtime::task::ExecutionFailure;
    use novarocks_failure_types::{FailureClass, FailureProjection};
    use novarocks_functions::KernelFailure;
    let program = analytic_program(1, 1, 2);
    for reason in [
        ExitReason::DemandEnded,
        ExitReason::Canceled,
        ExitReason::Failed,
    ] {
        let tracker = LayoutProbe::new("incremental sort page");
        let input = LayoutProbe::new("incremental input");
        let state = RuntimeState::default().with_test_query_memory();
        let binding = state
            .query_memory()
            .cloned()
            .unwrap()
            .for_operator("SortOperator", None);
        let owner = binding.operator_memory_context().unwrap().clone();
        let state = state.with_query_memory(Some(binding));
        let mut operator = analytic_operator(&program, &state, &tracker, false);
        let mut driver = TestDriver::with_pages(operator.as_mut(), state.error_state(), pages(4));
        let chunk = family_fixture::paid_input(&program, &input);
        let original_bytes = input.current();
        driver.input_without_output(chunk).unwrap();
        assert_eq!(input.current(), original_bytes);
        if matches!(reason, ExitReason::DemandEnded) {
            drop(driver);
            exit_now(operator.as_mut(), reason).unwrap();
        } else {
            driver.signal_eos().unwrap();
            let original = if matches!(reason, ExitReason::Canceled) {
                let error = ExecutionFailure::from(KernelFailure::Cancelled);
                state.error_state().set_error(error.clone());
                Some(error)
            } else {
                tracker.reject_above(tracker.current());
                None
            };
            let failure = driver.advance_to_boundary().unwrap_err();
            if let Some(original) = original {
                assert!(failure.same_occurrence(&original));
            } else {
                assert_eq!(failure.failure_fact().class(), FailureClass::Resource);
            }
            assert!(driver.drive().unwrap_err().same_occurrence(&failure));
            drop(driver);
            assert_eq!(
                ExitProbe::new().poll(operator.as_mut()),
                std::task::Poll::Ready(Ok(()))
            );
        }
        drop(operator);
        assert_eq!(tracker.current(), 0);
        assert_eq!(input.current(), 0);
        // The failure state may still own the original diagnostic.
        drop(state);
        assert_eq!(owner.context().unwrap().accounted_bytes(), 0);
    }
}

/// Check two live instances of the same compiled factory. Their input
/// partitions are already disjoint. Routing belongs to the exchange fixture.
#[test]
fn partition_topn_drains_each_lane_before_applying_late_peer_boundaries() {
    use novarocks_physical_plan::PartitionTopNType::{DenseRank, Rank, RowNumber};
    let order = Some(A_ASC_NULLS_FIRST);
    let rows = [0, 1].map(|lane| {
        [8, 6, 4, 2, 1, 4, 2, 1]
            .into_iter()
            .enumerate()
            .map(|(i, score)| (Some(lane), Some(score), lane * 10 + i as i64))
            .collect::<Vec<_>>()
    });
    for kind in [RowNumber, Rank, DenseRank] {
        let input = rows.concat();
        let program = partition_program_at_width(&input, kind, 2, order, 2);
        let state = RuntimeState::default();
        let factory = SortOperatorFactory::try_new(
            program.clone(),
            ProgramNodeId::new(1),
            state.error_state(),
        )
        .unwrap()
        .with_prompt(true);
        let mut operators = [0, 1].map(|lane| {
            let mut op = factory.create(2, lane);
            op.set_construction_factory(aggregate_fixture::runtime_construction_factory(
                LayoutProbe::new("ranked lane"),
                state.error_state(),
            ));
            op.prepare().unwrap();
            op.bind_runtime_state(&state).unwrap();
            op
        });
        let [mut left, mut right] = operators
            .each_mut()
            .map(|op| TestDriver::with_pages(op.as_mut(), state.error_state(), small_pages()));
        left.input_without_output(partition_chunk(&program, &rows[0][..5]))
            .unwrap();
        right
            .input_without_output(partition_chunk(&program, &rows[1][..5]))
            .unwrap();
        left.input_without_output(partition_chunk(&program, &rows[0][5..]))
            .unwrap();
        left.signal_eos().unwrap();
        let mut result = left.collect_until_finished().unwrap();
        assert!(matches!(right.next(), NextStep::NeedInput));
        right
            .input_without_output(partition_chunk(&program, &rows[1][5..]))
            .unwrap();
        right.signal_eos().unwrap();
        result.extend(right.collect_until_finished().unwrap());
        assert_eq!(
            int64_rows(&result),
            partition_oracle(&input, kind, 2, order)
        );
    }
}
