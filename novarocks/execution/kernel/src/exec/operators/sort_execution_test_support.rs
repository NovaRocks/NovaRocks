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

//! Drive an original complete program or its Sort operator using the
//! corresponding preparation and memory scope.

use super::compiled_sort::SortOperatorFactory;
use crate::exec::chunk::Chunk;
use crate::exec::pipeline::{
    executor::run_compiled_component_with_state, operator::InputConstructionFactory,
    operator_factory::OperatorFactory, test_driver::TestDriver,
};
use crate::runtime::{
    execution_runtime::{component_worker_with_memory, test_memory_manager},
    function_set::SealedExecutionFunctionSet,
    runtime_state::RuntimeState,
    task::{CompiledWriterBindings, ExecutionResult},
};
use novarocks_local_program::{LocalProgram, ProgramNodeId};
use std::sync::Arc;

fn with_worker(
    functions: Arc<SealedExecutionFunctionSet>,
    run: impl FnOnce(RuntimeState) -> ExecutionResult<Vec<Chunk>>,
) -> ExecutionResult<Vec<Chunk>> {
    let (runtime, _memory, _pump) = component_worker_with_memory(functions, test_memory_manager());
    let result = run(RuntimeState::for_local_execution(
        None,
        None,
        None,
        None,
        Some(Arc::clone(&runtime)),
    ));
    let drivers = runtime.shutdown_driver_execution();
    let sinks = runtime.shutdown_sink_io();
    let chunks = result?;
    drivers?;
    sinks?;
    Ok(chunks)
}

/// Prepare the full component with its own query binding and join its drivers.
pub fn run_funded_program_for_test(
    program: Arc<LocalProgram>,
    functions: Arc<SealedExecutionFunctionSet>,
) -> ExecutionResult<Vec<Chunk>> {
    with_worker(functions, |state| {
        run_compiled_component_with_state(
            program,
            Arc::new(state.with_test_query_memory()),
            CompiledWriterBindings::default(),
        )
    })
}

/// The standalone Sort consumes the exact columns and construction owner
/// supplied by its caller. It has no separate query memory binding.
pub fn run_sort_for_test(
    program: Arc<LocalProgram>,
    node: ProgramNodeId,
    functions: Arc<SealedExecutionFunctionSet>,
    construction: Arc<dyn InputConstructionFactory>,
    chunks: &[Chunk],
) -> ExecutionResult<Vec<Chunk>> {
    with_worker(functions, |state| {
        let factory = SortOperatorFactory::try_new(program, node, state.error_state())?;
        let mut operator = factory.create(1, 0);
        operator.set_construction_factory(construction);
        operator.prepare()?;
        operator.bind_runtime_state(&state)?;
        let mut driver = TestDriver::new(operator.as_mut(), &state);
        for chunk in chunks {
            driver.input_without_output(chunk.clone())?;
        }
        driver.signal_eos()?;
        driver.collect_until_finished()
    })
}

/// Sample the original operator after sealing two runs, after the first
/// merge step and after dropping the driver and operator. The caller must
/// install the attribution hook in its isolated test process.
pub fn sort_retention_for_test(
    program: Arc<LocalProgram>,
    node: ProgramNodeId,
    construction: Arc<dyn InputConstructionFactory>,
    chunk: &Chunk,
) -> ExecutionResult<[u64; 3]> {
    use crate::exec::pipeline::driver_step::WorkPages;
    use novarocks_connector_api::connector::{ENGINE_OUTPUT_POLICY, ScanOutputPolicy};
    use novarocks_memory::MemoryConsumer;
    use std::num::NonZeroU32;

    let state = RuntimeState::default().with_test_query_memory();
    let factory = SortOperatorFactory::try_new(program, node, state.error_state())?;
    let binding = state
        .query_memory()
        .unwrap()
        .clone()
        .for_operator(factory.memory_role(), None);
    let query = binding.memory_context().query().clone();
    let state = state.with_query_memory(Some(binding));
    let used = || {
        query
            .top_consumers()
            .into_iter()
            .filter(|e| e.consumer == MemoryConsumer::Named("SortOperator"))
            .map(|e| e.bytes)
            .sum::<u64>()
    };
    let mut operator = factory.create(1, 0);
    operator.set_construction_factory(construction);
    operator.prepare()?;
    operator.bind_runtime_state(&state)?;
    let pages = WorkPages::new(ScanOutputPolicy {
        max_rows: NonZeroU32::new(64).unwrap(),
        ..ENGINE_OUTPUT_POLICY
    });
    let mut driver = TestDriver::with_pages(operator.as_mut(), state.error_state(), pages);
    assert_eq!(chunk.len(), 2);
    for _ in 0..64 {
        driver.input_without_output(chunk.clone())?;
    }
    let sealed = used();
    driver.signal_eos()?;
    let step = driver.drive()?;
    assert!(step.output.is_none());
    let merging = used();
    drop(driver);
    drop(operator);
    Ok([sealed, merging, used()])
}
