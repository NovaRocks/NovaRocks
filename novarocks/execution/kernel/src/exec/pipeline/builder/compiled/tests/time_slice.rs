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

#[test]
fn compiled_window_preserves_sorted_lag_pages_at_zero_and_large_slices() {
    let (program, expected) = super::super::compiled_window_tests::sliced_window_program();
    let policy = ScanOutputPolicy {
        max_rows: NonZeroU32::new(2).unwrap(),
        ..ENGINE_OUTPUT_POLICY
    };
    // A fixed lag is ready as each sorted row arrives, including a partition head.
    let expected = expected.chunks(2).map(<[_]>::to_vec).collect::<Vec<_>>();
    assert_eq!(run_both_slices(&program, policy), expected);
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
