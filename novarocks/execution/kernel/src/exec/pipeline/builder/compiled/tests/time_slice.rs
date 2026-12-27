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

//! Compare the actual delivery sequence under two worker time slices.

use std::{num::NonZeroU32, sync::Arc, time::Duration};

use novarocks_connector_api::connector::{ENGINE_OUTPUT_POLICY, ScanOutputPolicy};
use novarocks_local_program::LocalProgram;

use super::super::family_fixture::{
    delivery::{DeliveredBatches, DeliveryBuffer, RecordingSink},
    int64_rows,
};
use crate::{
    exec::{
        chunk::Chunk,
        pipeline::{
            binding::{ExchangeBindings, ScanBindings},
            executor::{
                PreparedPipelineExecution, prepare_compiled_program_with_sink_materializer,
            },
        },
    },
    runtime::{
        ExecutionRuntime,
        execution_runtime::test_execution_runtime_with_slice,
        runtime_state::RuntimeState,
        task::{
            CompiledWriterBindings, ExecutionResult, io::NoopTaskEventSink,
            sink::MaterializedCompiledSink,
        },
    },
};

fn prepare_delivery(
    program: Arc<LocalProgram>,
    policy: ScanOutputPolicy,
    runtime: &Arc<ExecutionRuntime>,
    sink: RecordingSink,
) -> PreparedPipelineExecution {
    prepare_delivery_with_profile(program, policy, runtime, sink, None)
}

fn prepare_delivery_with_profile(
    program: Arc<LocalProgram>,
    policy: ScanOutputPolicy,
    runtime: &Arc<ExecutionRuntime>,
    sink: RecordingSink,
    profiler: Option<crate::runtime::profile::Profiler>,
) -> PreparedPipelineExecution {
    let state = Arc::new(
        RuntimeState::for_local_execution(None, None, None, None, Some(runtime.clone()))
            .with_test_query_memory(),
    );
    prepare_compiled_program_with_sink_materializer(
        program,
        |_, authors| {
            authors.seal().expect("no summary outputs");
            Ok(MaterializedCompiledSink::single(Box::new(sink)))
        },
        ExchangeBindings::default(),
        ScanBindings::default(),
        CompiledWriterBindings::default(),
        None,
        profiler,
        1,
        policy,
        state,
        Arc::new(NoopTaskEventSink),
        None,
    )
    .expect("prepare production drivers on the shared runtime")
}

fn collect_compiled_batches(
    program: &Arc<LocalProgram>,
    output_policy: ScanOutputPolicy,
    scans: ScanBindings,
    slice: Duration,
) -> ExecutionResult<DeliveredBatches> {
    collect_profiled_batches(program, output_policy, scans, slice, None)
}

pub(super) fn collect_profiled_batches(
    program: &Arc<LocalProgram>,
    output_policy: ScanOutputPolicy,
    scans: ScanBindings,
    slice: Duration,
    profiler: Option<crate::runtime::profile::Profiler>,
) -> ExecutionResult<DeliveredBatches> {
    let runtime = test_execution_runtime_with_slice(slice);
    let result: ExecutionResult<DeliveredBatches> = (|| {
        let state = Arc::new(
            RuntimeState::for_local_execution(None, None, None, None, Some(runtime.clone()))
                .with_test_query_memory(),
        );
        let delivered = DeliveryBuffer::default();
        let sink = Box::new(RecordingSink::new(delivered.clone()));
        let prepared = prepare_compiled_program_with_sink_materializer(
            program.clone(),
            |_, authors| {
                authors
                    .seal()
                    .expect("single output fixture has no summaries");
                Ok(MaterializedCompiledSink::single(sink))
            },
            ExchangeBindings::default(),
            scans,
            CompiledWriterBindings::default(),
            None,
            profiler,
            1,
            output_policy,
            state,
            Arc::new(NoopTaskEventSink),
            None,
        )
        .map_err(|error| error.cause().clone())?;
        let running = prepared.start();
        running.join()?;
        assert!(
            running.stopped_fact().is_some(),
            "original drivers have actually stopped"
        );
        Ok(delivered.take())
    })();
    let drivers = runtime.shutdown_driver_execution();
    let sinks = runtime.shutdown_sink_io();
    let result = result?;
    drivers?;
    sinks?;
    Ok(result)
}

fn run_both_slices(
    program: &Arc<LocalProgram>,
    policy: ScanOutputPolicy,
) -> Vec<Vec<Vec<Option<i64>>>> {
    let batches = [Duration::ZERO, Duration::from_secs(30)].map(|slice| {
        let delivered = collect_compiled_batches(program, policy, ScanBindings::default(), slice)
            .unwrap_or_else(|error| panic!("run compiled program with {slice:?} slice: {error}"));
        assert_eq!(delivered.eof, 1);
        delivered
            .chunks
            .iter()
            .map(|chunk| int64_rows(std::slice::from_ref(chunk)))
            .collect::<Vec<_>>()
    });
    let [short, long] = batches;
    assert_eq!(short, long, "row contents, order and batch boundaries");
    short
}

#[test]
fn compiled_unnest_keeps_all_batch_boundaries_at_zero_and_large_slices() {
    let (program, rows) = super::table_function::sliced_unnest_program();
    let policy = ScanOutputPolicy {
        max_rows: NonZeroU32::new(4).unwrap(),
        ..ENGINE_OUTPUT_POLICY
    };
    let expected = rows.chunks(4).map(<[_]>::to_vec).collect::<Vec<_>>();
    assert_eq!(run_both_slices(&program, policy), expected);
}

/// Run the analytic sort from the same compiled graph separately so the
/// input boundaries can be checked independently of window output batching.
fn window_sort_pages(program: &Arc<LocalProgram>, policy: ScanOutputPolicy) -> Vec<Chunk> {
    use super::super::{aggregate_fixture, family_fixture};
    use crate::exec::{
        operators::compiled_sort::SortOperatorFactory,
        pipeline::{
            driver_step::WorkPages, operator_factory::OperatorFactory, test_driver::TestDriver,
        },
    };
    use crate::runtime::layout_probe::LayoutProbe;
    use novarocks_local_program::ProgramNodeKind;

    let sort = program
        .graph()
        .nodes()
        .iter()
        .find_map(|node| match node.kind() {
            ProgramNodeKind::Analytic { input, .. } => Some(*input),
            _ => None,
        })
        .unwrap();
    let state = RuntimeState::default().with_test_query_memory();
    let factory = SortOperatorFactory::try_new(program.clone(), sort, state.error_state()).unwrap();
    let binding = state
        .query_memory()
        .cloned()
        .unwrap()
        .for_operator(factory.memory_role(), None);
    let state = state.with_query_memory(Some(binding));
    let mut operator = factory.create(1, 0);
    operator.set_construction_factory(aggregate_fixture::runtime_construction_factory(
        LayoutProbe::new("window input sort"),
        state.error_state(),
    ));
    operator.prepare().unwrap();
    operator.bind_runtime_state(&state).unwrap();
    let input = family_fixture::paid_input(program, &LayoutProbe::new("unsorted window rows"));
    let mut driver = TestDriver::with_pages(
        operator.as_mut(),
        state.error_state(),
        WorkPages::new(policy),
    );
    driver.input_without_output(input).unwrap();
    driver.signal_eos().unwrap();
    driver.collect_until_finished().unwrap()
}

#[test]
fn compiled_window_preserves_sorted_lag_pages_at_zero_and_large_slices() {
    let (program, expected) = super::super::compiled_window_tests::sliced_window_program();
    for cap in [2, 3, 4] {
        let policy = ScanOutputPolicy {
            max_rows: NonZeroU32::new(cap).unwrap(),
            ..ENGINE_OUTPUT_POLICY
        };
        // Fixed LAG is ready at every arrival, including a partition head.
        // For cap 2 the fourth page straddles the five- and three-row partitions.
        let expected = expected
            .chunks(cap as usize)
            .map(<[_]>::to_vec)
            .collect::<Vec<_>>();
        let sorted = window_sort_pages(&program, policy);
        assert_eq!(sorted.len(), expected.len());
        for (batch, rows) in sorted.iter().zip(&expected) {
            let input = rows.iter().map(|row| row[..3].to_vec()).collect::<Vec<_>>();
            assert_eq!(int64_rows(std::slice::from_ref(batch)), input);
        }
        assert_eq!(run_both_slices(&program, policy), expected);
    }
}

#[test]
fn sort_page_boundaries_control_which_lag_partitions_have_been_evaluated() {
    use novarocks_failure_types::{FailureClass, FailureProjection};
    for cap in [2, 3] {
        let policy = ScanOutputPolicy {
            max_rows: NonZeroU32::new(cap).unwrap(),
            ..ENGINE_OUTPUT_POLICY
        };
        for (limit, mixed) in [
            (None, false),
            (Some(1), false),
            (None, true),
            (Some(1), true),
        ] {
            let program = super::super::compiled_window_tests::ordered_lag_program(limit, mixed);
            let sorted = window_sort_pages(&program, policy);
            let lengths = sorted.iter().map(Chunk::len).collect::<Vec<_>>();
            assert_eq!(lengths, if cap == 2 { vec![2, 1] } else { vec![3] });
            for slice in [Duration::ZERO, Duration::from_secs(30)] {
                let runtime = test_execution_runtime_with_slice(slice);
                let received = DeliveryBuffer::default();
                let prepared = prepare_delivery(
                    program.clone(),
                    policy,
                    &runtime,
                    RecordingSink::new(received.clone()),
                );
                let running = prepared.start();
                let result = running.join();
                assert!(running.stopped_fact().is_some());
                runtime.shutdown_driver_execution().unwrap();
                runtime.shutdown_sink_io().unwrap();
                let delivered = received.take();
                let rows = int64_rows(&delivered.chunks);
                if cap == 2 {
                    // One ready row reaches the half-page handoff threshold.
                    let mut first = vec![Some(1), Some(10), Some(1), Some(-1)];
                    if mixed {
                        first.push(Some(1));
                    }
                    assert_eq!(rows, [first]);
                } else {
                    assert!(rows.is_empty());
                }
                if cap == 2 && limit.is_some() {
                    result.expect("the first output ends demand before the next sort page");
                    assert_eq!(delivered.eof, 1);
                } else {
                    let error = result.unwrap_err();
                    assert_eq!(error.failure_fact().class(), FailureClass::Data, "{error}");
                    assert!(
                        error.to_string().contains("must be non-negative"),
                        "{error}"
                    );
                    let site = error.window_site().expect("original failing LAG row");
                    assert_eq!(site.context.partition_ordinal(), 1);
                    assert_eq!(site.context.call_ordinal(), 0);
                    assert_eq!(site.row.position, 0);
                }
            }
        }
    }
}

#[test]
fn compiled_distinct_intersect_keeps_tail_outputs_at_zero_and_large_slices() {
    let (program, _) = super::super::set_op_pipelines::tests::sliced_intersect_program();
    let policy = ScanOutputPolicy {
        max_rows: NonZeroU32::new(3).unwrap(),
        ..ENGINE_OUTPUT_POLICY
    };
    // The sole build driver owns keys 0..20 and NULL in that order.
    // Check each nonempty three-key visit range after INTERSECT membership:
    // the 6..9 and 15..18 ranges retain two keys, and 21 retains NULL.
    let expected = [
        vec![Some(7), Some(8)],
        vec![Some(9), Some(10), Some(11)],
        vec![Some(12), Some(13), Some(14)],
        vec![Some(15), Some(16)],
        vec![None],
    ]
    .map(|page| page.into_iter().map(|key| vec![key]).collect::<Vec<_>>());
    assert_eq!(run_both_slices(&program, policy), expected);
}

#[test]
fn compiled_hot_key_probe_keeps_duplicate_outputs_at_zero_and_large_slices() {
    let (program, expected) = super::super::join_tests::sliced_probe_program();
    let policy = ScanOutputPolicy {
        max_rows: NonZeroU32::new(4).unwrap(),
        ..ENGINE_OUTPUT_POLICY
    };
    // Five hot probes each match build rows 10 through 26. A page can
    // start a probe and visit at most three of those matches. Pages may
    // also close a probe and start the next one, or only visit candidates.
    let lengths = [
        3, 4, 4, 4, 3, 4, 4, 4, 4, 3, 4, 4, 4, 3, 4, 4, 4, 4, 3, 4, 4, 4, 2,
    ];
    let mut rows = expected.as_slice();
    let expected = lengths.map(|len| {
        let (page, remaining) = rows.split_at(len);
        rows = remaining;
        page.to_vec()
    });
    assert!(rows.is_empty());
    assert_eq!(run_both_slices(&program, policy), expected);
}

#[test]
fn compiled_grouped_count_keeps_outputs_at_zero_and_large_slices() {
    let (program, _) = super::super::aggregate_tests::sliced_aggregate_program();
    let policy = ScanOutputPolicy {
        max_rows: NonZeroU32::new(3).unwrap(),
        ..ENGINE_OUTPUT_POLICY
    };
    let mut rows = (0..4_109)
        .map(|key| vec![Some(key), Some(1 + key % 3)])
        .collect::<Vec<_>>();
    rows.push(vec![None, Some(2)]);
    let expected = rows.chunks(3).map(<[_]>::to_vec).collect::<Vec<_>>();
    assert_eq!(expected.len(), 1_370);
    assert_eq!(run_both_slices(&program, policy), expected);
}

#[test]
fn compiled_scan_preserves_projected_batches_across_time_slices() {
    use super::super::scan_tests::{bound, input};
    use crate::runtime::task::scan::compiled_fixture::{FixtureScanOp, rows, scan_program};

    let program = scan_program(1, true);
    let policy = ScanOutputPolicy {
        max_rows: NonZeroU32::new(2).unwrap(),
        ..ENGINE_OUTPUT_POLICY
    };
    let [short, long] = [Duration::ZERO, Duration::from_secs(30)].map(|slice| {
        let op = FixtureScanOp::new(input(&program), false);
        let delivered = collect_compiled_batches(&program, policy, bound(&op), slice)
            .expect("compiled scan and original residual run");
        assert_eq!(delivered.eof, 1);
        assert_eq!(op.claims(), 1);
        assert_eq!(op.chunks_delivered(), 3);
        assert_eq!(op.closes(), 1);
        assert_eq!(op.terminations(), 0);
        delivered
            .chunks
            .iter()
            .map(|chunk| rows(std::slice::from_ref(chunk)))
            .collect::<Vec<_>>()
    });
    assert_eq!(short, long);
    assert_eq!(short, [vec![(80, 8), (90, 9)], vec![(200, 20)]]);
}

mod backpressure;
mod fairness;
mod position_shard;

#[test]
fn segment_and_topn_page_boundaries_ignore_the_worker_slice() {
    use super::super::sort_tests::{A_ASC_NULLS_LAST, ROWS, Shape, oracle, program};
    let keys = [A_ASC_NULLS_LAST];
    for (shape, limit, offset) in [
        (Shape::Sort, None, 0),
        (
            Shape::TopN {
                limit: 5,
                offset: 2,
            },
            Some(5),
            2,
        ),
    ] {
        let program = program(&keys, shape);
        let expected = oracle(&ROWS, &keys, limit, offset);
        for cap in [1, 3, 5] {
            let policy = ScanOutputPolicy {
                max_rows: NonZeroU32::new(cap).unwrap(),
                ..ENGINE_OUTPUT_POLICY
            };
            let actual = run_both_slices(&program, policy);
            assert_eq!(
                actual,
                expected
                    .chunks(cap as usize)
                    .map(<[_]>::to_vec)
                    .collect::<Vec<_>>()
            );
        }
    }
}

#[test]
fn sort_retains_one_input_charge_and_exits_under_partial_demand() {
    use super::super::{
        aggregate_fixture, family_fixture,
        sort_tests::{A_ASC_NULLS_LAST, Shape, program},
    };
    use crate::exec::{
        operators::compiled_sort::SortOperatorFactory,
        pipeline::{
            driver_step::WorkPages,
            operator::ExitReason,
            operator_exit::test_support::{ExitProbe, exit_now},
            operator_factory::OperatorFactory,
            step::NextStep,
            test_driver::TestDriver,
        },
    };
    use crate::runtime::{layout_probe::LayoutProbe, task::ExecutionFailure};
    use novarocks_functions::KernelFailure;
    use novarocks_local_program::ProgramNodeId;
    use novarocks_memory::MemoryConsumer;
    for (shape, receive, failure) in [
        (Shape::Sort, false, None),
        (Shape::Sort, true, None),
        (Shape::Sort, false, Some(KernelFailure::Cancelled)),
        (Shape::Sort, true, Some(KernelFailure::DeadlineExceeded)),
        (
            Shape::TopN {
                limit: 8,
                offset: 0,
            },
            true,
            Some(KernelFailure::Cancelled),
        ),
    ] {
        let program = program(&[A_ASC_NULLS_LAST], shape);
        let original = LayoutProbe::new("input before sort");
        let chunk = family_fixture::paid_input(&program, &original);
        let original_bytes = original.current();
        let state = RuntimeState::default().with_test_query_memory();
        let factory = SortOperatorFactory::try_new(
            program.clone(),
            ProgramNodeId::new(1),
            state.error_state(),
        )
        .unwrap();
        assert_eq!(factory.memory_role(), "SortOperator");
        let binding = state
            .query_memory()
            .cloned()
            .unwrap()
            .for_operator(factory.memory_role(), None);
        let owner = binding.operator_memory_context().unwrap().clone();
        let state = state.with_query_memory(Some(binding));
        let mut op = factory.create(1, 0);
        op.set_construction_factory(aggregate_fixture::runtime_construction_factory(
            LayoutProbe::new("sort output"),
            state.error_state(),
        ));
        op.prepare().unwrap();
        op.bind_runtime_state(&state).unwrap();
        let policy = ScanOutputPolicy {
            max_rows: NonZeroU32::new(2).unwrap(),
            ..ENGINE_OUTPUT_POLICY
        };
        let mut driver =
            TestDriver::with_pages(op.as_mut(), state.error_state(), WorkPages::new(policy));
        driver.accept_without_output(chunk).unwrap();
        let mut committed = 0;
        let mut yields = 0;
        loop {
            let step = driver.drive().unwrap();
            committed += step.committed_rows;
            assert!(step.output.is_none());
            if matches!(step.next, NextStep::NeedInput) {
                break;
            }
            assert!(matches!(step.next, NextStep::Runnable));
            yields += 1;
        }
        assert!(yields > 0);
        assert_eq!(committed, 8);
        assert_eq!(
            owner.context().unwrap().consumer(),
            &MemoryConsumer::Named("SortOperator")
        );
        assert_eq!(original.current(), original_bytes);
        driver.signal_eos().unwrap();
        let first = if receive {
            let first = driver.advance_to_boundary().unwrap().output.unwrap();
            assert_eq!(first.len(), 2);
            Some(first)
        } else {
            let step = driver.drive().unwrap();
            assert!(step.output.is_none() && matches!(step.next, NextStep::Runnable));
            None
        };
        if let Some(failure) = failure {
            let cause = ExecutionFailure::from(failure);
            state.error_state().set_error(cause.clone());
            assert_eq!(driver.drive().unwrap_err(), cause);
            assert_eq!(driver.drive().unwrap_err(), cause);
            drop(driver);
            assert_eq!(
                ExitProbe::new().poll(op.as_mut()),
                std::task::Poll::Ready(Ok(()))
            );
        } else {
            drop(driver);
            exit_now(op.as_mut(), ExitReason::DemandEnded).unwrap();
        }
        drop(op);
        if let Some(rows) = first {
            assert_eq!(
                int64_rows(&[rows]),
                [vec![Some(-4), Some(8)], vec![Some(1), Some(3)]]
            );
        }
        assert_eq!(original.current(), 0);
        assert_eq!(owner.context().unwrap().accounted_bytes(), 0);
    }
}

#[test]
fn input_already_accepted_by_sort_parks_one_growth_then_resumes_or_cancels() {
    use super::super::{
        aggregate_fixture, family_fixture,
        sort_tests::{A_ASC_NULLS_LAST, ROWS, Shape, oracle, program},
    };
    use crate::exec::{
        operators::compiled_sort::SortOperatorFactory,
        pipeline::{
            PressureTask,
            input::RawInput,
            operator::ExitReason,
            operator_exit::test_support::exit_now,
            operator_factory::OperatorFactory,
            step::{InputResult, NextStep},
        },
    };
    use crate::runtime::{layout_probe::LayoutProbe, task::ExecutionFailure};
    use novarocks_functions::KernelFailure;
    use novarocks_local_program::ProgramNodeId;

    let keys = [A_ASC_NULLS_LAST];
    let program = program(&keys, Shape::Sort);
    for cancel in [false, true] {
        let pressure = PressureTask::new(64 << 20);
        let pool = pressure.task.query().pool();
        let capacity = pool.capacity_bytes();
        let original = LayoutProbe::new("accepted sort input");
        let input = family_fixture::paid_input(&program, &original);
        let control = pressure.state.error_state();
        let factory =
            SortOperatorFactory::try_new(program.clone(), ProgramNodeId::new(1), control.clone())
                .unwrap();
        let binding = pressure
            .state
            .query_memory()
            .cloned()
            .unwrap()
            .for_operator(factory.memory_role(), None);
        let state = RuntimeState::default().with_query_memory(Some(binding));
        let mut op = factory.create(1, 0);
        op.set_construction_factory(aggregate_fixture::runtime_construction_factory(
            LayoutProbe::new("parked sort"),
            control.clone(),
        ));
        op.prepare().unwrap();
        op.bind_runtime_state(&state).unwrap();
        let input = pressure.growth_step(|ctx| op.try_push(ctx, RawInput::new(input)));
        assert!(matches!(input, InputResult::Accepted(Ok(_))));
        let mut held = pressure.task.growth();
        held.set_bytes(novarocks_memory::MemoryTrackingContext::TASK_GUARANTEE_BYTES as u64)
            .unwrap();
        pool.publish_capacity_bytes(1);
        let step = pressure.growth_step(|ctx| op.drive(ctx)).unwrap();
        assert_eq!(step.committed_rows, 8);
        let NextStep::Wait(wait) = step.next else {
            panic!("growth must park")
        };
        let posted = pool.outstanding_growth_bytes();
        assert!(posted > held.remaining_bytes());
        let step = pressure.growth_step(|ctx| op.drive(ctx)).unwrap();
        assert!(matches!(step.next, NextStep::Wait(_)));
        assert_eq!(pool.outstanding_growth_bytes(), posted);
        assert_eq!(step.committed_rows, 0);
        if cancel {
            let cause = ExecutionFailure::from(KernelFailure::Cancelled);
            control.set_error(cause.clone());
            assert_eq!(
                pressure.growth_step(|ctx| op.drive(ctx)).unwrap_err(),
                cause
            );
            exit_now(op.as_mut(), ExitReason::Canceled).unwrap();
        } else {
            pool.publish_capacity_bytes(capacity);
            pressure.pump.dispatch();
            assert!(wait.is_ready());
            let step = pressure.growth_step(|ctx| op.drive(ctx)).unwrap();
            assert_eq!(step.committed_rows, 0);
            assert!(matches!(step.next, NextStep::NeedInput));
            pressure.growth_step(|ctx| op.finish(ctx)).unwrap();
            let mut result = Vec::new();
            loop {
                let step = pressure.growth_step(|ctx| op.drive(ctx)).unwrap();
                result.extend(step.output);
                if matches!(step.next, NextStep::Finished) {
                    break;
                }
                assert!(matches!(step.next, NextStep::Runnable));
            }
            assert_eq!(int64_rows(&result), oracle(&ROWS, &keys, None, 0));
            exit_now(op.as_mut(), ExitReason::Finished).unwrap();
        }
        drop(op);
        drop(held);
        assert_eq!(pool.outstanding_growth_bytes(), 0);
        assert_eq!(original.current(), 0);
        pressure.runtime.shutdown_driver_execution().unwrap();
    }
}
