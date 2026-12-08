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

use novarocks_local_program::LocalProgram;
use novarocks_spi::connector::{ENGINE_OUTPUT_POLICY, ScanOutputPolicy};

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
        mem_tracker::MemTracker,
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
    let state = Arc::new(
        RuntimeState::for_local_execution(
            None,
            None,
            None,
            None,
            None,
            Some(MemTracker::new_root(
                "compiled scheduler contention fixture",
            )),
            Some(runtime.clone()),
        )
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
        None,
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
    let runtime = test_execution_runtime_with_slice(slice);
    let result: ExecutionResult<DeliveredBatches> = (|| {
        let state = Arc::new(
            RuntimeState::for_local_execution(
                None,
                None,
                None,
                None,
                None,
                Some(MemTracker::new_root("compiled time slice batch fixture")),
                Some(runtime.clone()),
            )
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
            None,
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
fn compiled_window_keeps_partition_outputs_at_zero_and_large_slices() {
    let (program, expected) = super::super::compiled_window_tests::sliced_window_program();
    let policy = ScanOutputPolicy {
        max_rows: NonZeroU32::new(2).unwrap(),
        ..ENGINE_OUTPUT_POLICY
    };
    let delivered = run_both_slices(&program, policy);
    assert!(delivered.len() > 1);
    assert_eq!(
        delivered.into_iter().flatten().collect::<Vec<_>>(),
        expected
    );
}

#[test]
fn compiled_distinct_intersect_keeps_tail_outputs_at_zero_and_large_slices() {
    let (program, expected) = super::super::set_op_pipelines::tests::sliced_intersect_program();
    let policy = ScanOutputPolicy {
        max_rows: NonZeroU32::new(3).unwrap(),
        ..ENGINE_OUTPUT_POLICY
    };
    let delivered = run_both_slices(&program, policy);
    assert!(delivered.len() > 1);
    // SQL promises membership here. The same physical execution also keeps
    // the exact sequence under both time slices, as checked above.
    let mut rows = delivered.into_iter().flatten().collect::<Vec<_>>();
    rows.sort();
    assert_eq!(rows, expected);
}

#[test]
fn compiled_hot_key_probe_keeps_duplicate_outputs_at_zero_and_large_slices() {
    let (program, expected) = super::super::join_tests::sliced_probe_program();
    let policy = ScanOutputPolicy {
        max_rows: NonZeroU32::new(4).unwrap(),
        ..ENGINE_OUTPUT_POLICY
    };
    let delivered = run_both_slices(&program, policy);
    assert!(delivered.len() > 1);
    let mut rows = delivered.into_iter().flatten().collect::<Vec<_>>();
    rows.sort();
    assert_eq!(rows, expected);
}

#[test]
fn compiled_grouped_count_keeps_outputs_at_zero_and_large_slices() {
    let (program, expected) = super::super::aggregate_tests::sliced_aggregate_program();
    let policy = ScanOutputPolicy {
        max_rows: NonZeroU32::new(3).unwrap(),
        ..ENGINE_OUTPUT_POLICY
    };
    let delivered = run_both_slices(&program, policy);
    assert_eq!(
        delivered.iter().map(Vec::len).collect::<Vec<_>>(),
        [4_096, 14]
    );
    let mut rows = delivered.into_iter().flatten().collect::<Vec<_>>();
    rows.sort();
    assert_eq!(rows, expected);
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
