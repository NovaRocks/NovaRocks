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

use novarocks_execution::runtime::{
    execution_runtime::{ExecutionRuntime, ExecutionRuntimeConfig},
    function_set::ExecutionFunctionSetBuilder,
    query_memory::QueryMemoryBinding,
};
use novarocks_execution_types::{StageId, TaskId, TaskIdentity};
use novarocks_functions::FunctionKind;
use std::sync::Arc;

fn runtime_config_and_functions(
    names: &[&str],
) -> (
    ExecutionRuntimeConfig,
    Arc<novarocks_execution::runtime::function_set::SealedExecutionFunctionSet>,
) {
    let actual = novarocks_builtin_functions::builtin_engine_function_catalog();
    let mut functions = ExecutionFunctionSetBuilder::new();
    for &name in names {
        functions
            .catalog_builder_mut()
            .register(
                actual
                    .definition(name, FunctionKind::Scalar)
                    .unwrap()
                    .clone(),
            )
            .unwrap();
    }
    (
        ExecutionRuntimeConfig {
            driver_threads: 1,
            task_concurrency: None,
            max_drivers_per_task: i32::MAX,
            driver_time_slice:
                novarocks_execution::runtime::execution_runtime::DEFAULT_DRIVER_TIME_SLICE,
            exchange_send_buffer_bytes: 1 << 20,
            cpu_timers: Default::default(),
            partitioning_buffer_bytes:
                novarocks_execution::runtime::execution_runtime::DEFAULT_PARTITIONING_BUFFER_BYTES,
            local_exchange_buffer_bytes: 1 << 20,
            runtime_filter_scan_wait_time_ms_override: None,
            runtime_filter_wait_timeout_ms_override: None,
            sink_io_worker_threads: 1,
            sink_io_max_blocking_threads: 1,
        },
        Arc::new(functions.seal().unwrap()),
    )
}

pub(crate) fn pooled_runtime_for_names(
    memory: Arc<novarocks_memory::LocalMemoryManager>,
    names: &[&str],
) -> (
    Arc<ExecutionRuntime>,
    novarocks_execution::runtime::node_memory::PoolNotificationPump,
) {
    let (config, functions) = runtime_config_and_functions(names);
    let pool = memory.pool_handle().unwrap();
    let runtime = Arc::new(
        ExecutionRuntime::new_worker(
            config,
            functions,
            memory,
            novarocks_execution::runtime::execution_runtime::ExchangeFlowLimits::default(),
        )
        .unwrap(),
    );
    let pump = runtime.node_memory().attach_pool(pool).unwrap();
    (runtime, pump)
}
pub(crate) fn task(binding: &QueryMemoryBinding) -> TaskIdentity {
    TaskIdentity::new(
        binding.execution(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}
