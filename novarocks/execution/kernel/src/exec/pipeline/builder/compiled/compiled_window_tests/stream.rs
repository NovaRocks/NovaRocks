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

use super::super::aggregate_fixture::runtime_construction_factory;
use super::*;
use crate::exec::pipeline::{input::RawInput, operator::Operator, step::InputResult};

struct Run {
    state: RuntimeState,
    operator: Box<dyn Operator>,
    pages: WorkPages,
    batch: RecordBatch,
    schema: ChunkSchemaRef,
    tracker: Arc<LayoutProbe>,
}

impl Run {
    fn new(rows: &[Row], calls: Vec<Call>, page: u32, prompt: bool) -> Self {
        let shape = Shape {
            partition: vec![P],
            order: vec![key(O, true, false)],
            calls,
        };
        let catalogue = installed_catalog();
        let program = compile(package(rows, 3, &shape, &catalogue, 1), &catalogue, 1);
        let (node, schema) = analytic(&program);
        let batch = sorted_input(rows, &shape, schema);
        let state = RuntimeState::default();
        let pages = pages(NonZeroU32::new(page).unwrap());
        let tracker = LayoutProbe::new("streaming window construction");
        let factory = WindowOperatorFactory::try_new_with_pages(
            program.clone(),
            node,
            state.error_state(),
            pages,
        )
        .unwrap()
        .with_prompt(prompt);
        let mut operator = factory.create(1, 0);
        operator.set_construction_factory(runtime_construction_factory(
            tracker.clone(),
            state.error_state(),
        ));
        operator.bind_runtime_state(&state).unwrap();
        operator.prepare().unwrap();
        Self {
            state,
            operator,
            pages,
            batch,
            schema: window_input_schema(&program),
            tracker,
        }
    }

    fn chunk(&self, start: usize, len: usize) -> Chunk {
        Chunk::try_new_with_chunk_schema(self.batch.slice(start, len), self.schema.clone()).unwrap()
    }

    fn driver(&mut self) -> TestDriver<'_, dyn Operator> {
        TestDriver::with_pages(self.operator.as_mut(), self.state.error_state(), self.pages)
    }
}

fn values(out: &[Chunk], column: usize) -> Vec<Option<i64>> {
    out.iter()
        .flat_map(|chunk| {
            chunk.columns()[column]
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
        })
        .collect()
}

#[test]
fn row_peer_and_partition_have_different_first_pages() {
    let rows = [
        vec![Some(1), Some(10), Some(3)],
        vec![Some(1), Some(10), Some(5)],
        vec![Some(1), Some(11), Some(2)],
    ];
    for (call, first) in [
        (Call::window("row_number", &[]), Some(1)),
        (
            Call::window(
                "lag",
                &[Arg::Column(X), Arg::Constant(1), Arg::Constant(99)],
            ),
            Some(99),
        ),
        (
            Call::aggregate("sum", &[Arg::Column(X)]).framed(
                WindowFrameUnits::Rows,
                WindowBound::UnboundedPreceding,
                WindowBound::CurrentRow,
            ),
            Some(3),
        ),
        (Call::window("ntile", &[Arg::Constant(2)]), None),
        (Call::window("lag", &[Arg::Column(X), Arg::Column(P)]), None),
    ] {
        let mut run = Run::new(&rows, vec![call], 8, true);
        let input = run.chunk(0, 1);
        let out = run.driver().input_and_collect(input).unwrap();
        assert_eq!(
            values(&out, 3),
            first.into_iter().map(Some).collect::<Vec<_>>()
        );
    }

    for prompt in [true, false] {
        for distance in [1, 2] {
            let sum = Call::aggregate("sum", &[Arg::Column(X)]);
            let lead = Call::window(
                "lead",
                &[Arg::Column(X), Arg::Constant(distance), Arg::Constant(99)],
            );
            let mut run = Run::new(&rows, vec![sum, lead], 8, prompt);
            let (first, empty, second) = (run.chunk(0, 2), run.chunk(2, 0), run.chunk(2, 1));
            let mut driver = run.driver();
            driver.input_without_output(first).unwrap();
            driver.input_without_output(empty).unwrap();
            let mut output = driver.input_and_collect(second).unwrap();
            let ready = 3 - distance as usize;
            assert_eq!(
                output.iter().map(Chunk::len).sum::<usize>(),
                if prompt { ready } else { 0 }
            );
            assert!(matches!(driver.next(), NextStep::NeedInput));
            driver.signal_eos().unwrap();
            output.extend(driver.collect_until_finished().unwrap());
            assert_eq!(
                output.iter().map(Chunk::len).collect::<Vec<_>>(),
                if prompt {
                    vec![ready, 3 - ready]
                } else {
                    vec![3]
                }
            );
            assert_eq!(values(&output, 3), [Some(8), Some(8), Some(10)]);
            assert_eq!(
                values(&output, 4),
                if distance == 1 {
                    [Some(5), Some(2), Some(99)]
                } else {
                    [Some(2), Some(99), Some(99)]
                }
            );
        }
    }
}

#[test]
fn first_error_follows_output_row_then_physical_call() {
    for (first_offset, reverse, expected, ordinal) in [
        (Some(1), false, "must not be NULL", 1),
        (Some(-1), false, "non-negative", 0),
        (Some(-1), true, "must not be NULL", 0),
    ] {
        // X is the lag distance and O the lead distance.
        let rows = [
            vec![Some(1), None, first_offset],
            vec![Some(1), None, Some(-1)],
        ];
        let mut calls = vec![
            Call::window("lag", &[Arg::Column(P), Arg::Column(X)]),
            Call::window("lead", &[Arg::Column(P), Arg::Column(O)]),
        ];
        if reverse {
            calls.reverse();
        }
        let mut run = Run::new(&rows, calls, 1, true);
        let input = run.chunk(0, 2);
        let mut driver = run.driver();
        driver.input_without_output(input).unwrap();
        driver.signal_eos().unwrap();
        let failure = driver.advance_to_boundary().unwrap_err();
        assert!(failure.to_string().contains(expected), "{failure}");
        let site = failure.window_site().unwrap();
        assert_eq!(site.context.call_ordinal(), ordinal);
        assert_eq!(site.row.position, 0);
        assert!(failure.same_occurrence(&driver.drive().unwrap_err()));
    }
}

#[test]
fn one_partition_per_row_has_distinct_work_and_page_boundaries() {
    let rows = (0..8192)
        .map(|k| vec![Some(k), Some(k), Some(1)])
        .collect::<Vec<Row>>();
    for (width, prompt) in [(8192, false), (8192, true), (64, false), (64, true)] {
        let mut run = Run::new(&rows, vec![Call::aggregate("count", &[])], 256, prompt);
        let chunks = (0..8192)
            .step_by(width)
            .map(|start| run.chunk(start, width))
            .collect::<Vec<_>>();
        let mut driver = run.driver();
        let mut out = Vec::new();
        for chunk in chunks {
            let InputResult::Accepted(step) = driver.try_push(RawInput::new(chunk)) else {
                panic!("input requested")
            };
            let mut step = step.unwrap();
            loop {
                out.extend(step.output);
                if matches!(step.next, NextStep::NeedInput) {
                    break;
                }
                assert!(matches!(step.next, NextStep::Runnable));
                step = driver.drive().unwrap();
            }
        }
        driver.signal_eos().unwrap();
        out.extend(driver.collect_until_finished().unwrap());
        let expected = match (width, prompt) {
            (8192, _) => [vec![255], vec![256; 31], vec![1]].concat(),
            (_, false) => vec![256; 32],
            (_, true) => [vec![63], vec![64; 127], vec![1]].concat(),
        };
        assert_eq!(out.iter().map(Chunk::len).collect::<Vec<_>>(), expected);
        assert_eq!(values(&out, 0), (0..8192).map(Some).collect::<Vec<_>>());
        assert_eq!(values(&out, 3), vec![Some(1); 8192]);
        let tracker = run.tracker.clone();
        drop(run);
        drop(out);
        assert_eq!(tracker.current(), 0);
    }
}

#[test]
fn one_segment_array_result_preserves_the_original_child_loan() {
    use arrow::array::ListArray;
    let tracker = LayoutProbe::new("window original source");
    let rows = [vec![Some(1), Some(1), Some(42)]];
    let mut run = Run::new(
        &rows,
        vec![Call::aggregate("array_agg", &[Arg::Column(X)])],
        1,
        true,
    );
    let mut input = run.chunk(0, 1);
    input.attach_test_source(&tracker);
    let initial = tracker.current();
    assert!(initial > 0);
    let original = input.columns()[X].to_data().buffers()[0].data_ptr();
    let mut driver = run.driver();
    driver.input_without_output(input).unwrap();
    driver.signal_eos().unwrap();
    let out = driver.collect_until_finished().unwrap();
    assert_eq!(out.len(), 1);
    let list = out[0].columns()[3]
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let loan = list.values().to_data().buffers()[0].clone();
    assert_eq!(loan.typed_data::<i64>(), &[42]);
    drop(out);
    drop(run);
    if loan.data_ptr() == original {
        assert_eq!(tracker.current(), initial);
    } else {
        assert_eq!(tracker.current(), 0);
    }
    drop(loan);
    assert_eq!(tracker.current(), 0);
}

#[test]
fn later_failure_discards_only_undelivered_rows() {
    let rows = [
        vec![Some(1), Some(10), Some(1)],
        vec![Some(2), Some(20), Some(-1)],
        vec![Some(3), Some(30), Some(1)],
    ];
    for prompt in [true, false] {
        for (page, first, expect_page) in
            [(1, 3, true), (4, 3, false), (4, 2, prompt), (2, 2, true)]
        {
            let lag = Call::window("lag", &[Arg::Column(O), Arg::Column(X), Arg::Constant(-1)]);
            let mut run = Run::new(
                &rows,
                vec![lag, Call::aggregate("count", &[])],
                page,
                prompt,
            );
            let first_input = run.chunk(0, first);
            let second = run.chunk(first, 3 - first);
            let mut driver = run.driver();
            let InputResult::Accepted(result) = driver.try_push(RawInput::new(first_input)) else {
                panic!("fresh input")
            };
            let mut delivered = Vec::new();
            let mut next = result;
            let failure = loop {
                let step = match next {
                    Ok(step) => step,
                    Err(failure) => break failure,
                };
                delivered.extend(step.output);
                match step.next {
                    NextStep::Runnable => next = driver.drive(),
                    NextStep::NeedInput => {
                        assert_eq!(first, 2);
                        let InputResult::Accepted(result) =
                            driver.try_push(RawInput::new(second.clone()))
                        else {
                            panic!("next input")
                        };
                        next = result;
                    }
                    other => panic!("unexpected {other:?}"),
                }
            };
            assert_eq!(
                values(&delivered, 3),
                if expect_page { vec![Some(-1)] } else { vec![] }
            );
            assert!(failure.to_string().contains("non-negative"), "{failure}");
            assert_eq!(
                failure.window_site().unwrap().context.partition_ordinal(),
                1
            );
        }
    }
}

#[test]
fn another_lanes_early_page_cannot_clear_a_required_window_failure() {
    use super::super::window_fixture::{LaneLayout, lane_package};
    use crate::exec::pipeline::{operator::ExitReason, operator_exit::test_support::exit_now};
    let rows = [
        vec![Some(1), Some(10), Some(1)],
        vec![Some(2), Some(20), Some(-1)],
        vec![Some(3), Some(30), Some(1)],
        vec![Some(4), Some(40), Some(1)],
    ];
    let shape = Shape {
        partition: vec![P],
        order: vec![key(O, true, false)],
        calls: vec![
            Call::window("lag", &[Arg::Column(O), Arg::Column(X), Arg::Constant(-1)]),
            Call::aggregate("count", &[]),
        ],
    };
    let catalog = installed_catalog();
    let package = lane_package(
        &rows,
        3,
        &shape,
        &catalog,
        2,
        None,
        LaneLayout {
            hash: vec![P],
            ..Default::default()
        },
    );
    let program = compile(package, &catalog, 2);
    let (node, schema) = analytic(&program);
    let batch = sorted_input(&rows, &shape, schema);
    let pages = pages(NonZeroU32::new(4).unwrap());
    for require_second in [false, true] {
        let state = RuntimeState::default();
        let factory = WindowOperatorFactory::try_new_with_pages(
            program.clone(),
            node,
            state.error_state(),
            pages,
        )
        .unwrap()
        .with_prompt(true);
        let lane = |id| {
            let mut operator = factory.create(2, id);
            let tracker = LayoutProbe::new("window lane");
            operator.set_construction_factory(runtime_construction_factory(
                tracker.clone(),
                state.error_state(),
            ));
            operator.bind_runtime_state(&state).unwrap();
            operator.prepare().unwrap();
            Run {
                state: state.clone(),
                operator,
                pages,
                batch: batch.clone(),
                schema: window_input_schema(&program),
                tracker,
            }
        };
        let mut left = lane(0);
        let mut right = lane(1);
        // Drive the two consumers at explicit partition boundaries. X=-1
        // has only been inspected as part of the next input, not demanded
        // as an offset. The other driver may already satisfy a finite limit.
        let first = left.chunk(0, 2);
        let good = right.chunk(2, 2);
        let out = left.driver().input_and_collect(first).unwrap();
        assert_eq!(values(&out, 3), [Some(-1)]);
        assert!(state.error().is_none());
        let admitted = right.driver().input_and_collect(good).unwrap();
        assert_eq!(values(&admitted, 3), [Some(-1)]);
        if require_second {
            let failure = {
                let mut driver = left.driver();
                driver.signal_eos().unwrap();
                driver.advance_to_boundary().unwrap_err()
            };
            assert!(failure.to_string().contains("non-negative"), "{failure}");
            exit_now(right.operator.as_mut(), ExitReason::DemandEnded).unwrap();
            assert!(state.error().unwrap().same_occurrence(&failure));
        } else {
            exit_now(left.operator.as_mut(), ExitReason::DemandEnded).unwrap();
            exit_now(right.operator.as_mut(), ExitReason::DemandEnded).unwrap();
            assert!(state.error().is_none());
        }
    }
}

#[test]
fn fixed_lag_keeps_the_first_amount_without_retaining_the_wide_column() {
    use crate::exec::operators::family_fixture::constant_sources::{i64 as integer, null};
    use arrow::array::StringArray;
    use arrow::buffer::{Buffer, OffsetBuffer};
    use arrow::datatypes::DataType;
    use novarocks_scalar_types::FunctionValueType;

    const DISTANCE: usize = 65_536;
    const WIDTH: usize = 8192;
    const ROWS: usize = 64;
    let shape = Shape {
        partition: vec![P],
        order: vec![key(O, true, false)],
        calls: vec![Call::window(
            "lag",
            &[Arg::Column(X), Arg::Constant(DISTANCE as i64)],
        )],
    };
    let types = [
        FunctionValueType::new(DataType::Int64, false),
        FunctionValueType::new(DataType::Int64, false),
        FunctionValueType::new(DataType::Int64, false),
        FunctionValueType::new(DataType::Utf8, true),
    ];
    let catalogue = installed_catalog();
    let program = compile(
        super::super::window_fixture::package_typed(
            &[vec![integer(1), integer(0), integer(17), null()]],
            &types,
            &shape,
            &catalogue,
            1,
        ),
        &catalogue,
        1,
    );
    let (_, schema) = analytic(&program);
    let input_schema = window_input_schema(&program);
    let state = RuntimeState::default();
    let page = NonZeroU32::new(ROWS as u32).unwrap();
    let mut operator = tracked_operator(&program, page, &state);
    let mut driver = TestDriver::with_pages(operator.as_mut(), state.error_state(), pages(page));
    let mut rows = 0;
    for start in (0..=DISTANCE).step_by(ROWS) {
        let len = ROWS.min(DISTANCE + 1 - start);
        let owner = Arc::new(vec![b'a' + (start / ROWS % 26) as u8; WIDTH * len]);
        let lifetime = Arc::downgrade(&owner);
        let pointer = std::ptr::NonNull::new(owner.as_ptr().cast_mut()).unwrap();
        // SAFETY: the buffer owns this immutable allocation for its entire lifetime.
        let bytes = unsafe { Buffer::from_custom_allocation(pointer, owner.len(), owner) };
        let payload = StringArray::new(
            OffsetBuffer::new(
                (0..=len)
                    .map(|n| (n * WIDTH) as i32)
                    .collect::<Vec<_>>()
                    .into(),
            ),
            bytes,
            None,
        );
        let positions = start..start + len;
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1; len])),
                Arc::new(Int64Array::from_iter_values(
                    positions.clone().map(|i| i as i64),
                )),
                Arc::new(Int64Array::from_iter_values(
                    positions.map(|i| i as i64 + 17),
                )),
                Arc::new(payload),
            ],
        )
        .unwrap();
        let mut output = driver
            .input_and_collect(
                Chunk::try_new_with_chunk_schema(batch, input_schema.clone()).unwrap(),
            )
            .unwrap();
        if start == DISTANCE {
            driver.signal_eos().unwrap();
            output.extend(driver.collect_until_finished().unwrap());
        }
        assert_eq!(output.iter().map(Chunk::len).sum::<usize>(), len);
        for value in values(&output, 4) {
            assert_eq!(value, (rows == DISTANCE).then_some(17));
            rows += 1;
        }
        let alias = output.last().unwrap().columns()[3].clone();
        drop(output);
        assert_eq!(
            alias
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0)
                .len(),
            WIDTH
        );
        assert!(lifetime.upgrade().is_some());
        drop(alias);
        assert!(
            lifetime.upgrade().is_none(),
            "wide source at row {start} survived its last alias"
        );
    }
    assert_eq!(rows, DISTANCE + 1);
}
