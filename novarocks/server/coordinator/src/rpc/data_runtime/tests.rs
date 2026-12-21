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

use super::CoordinatorDataRuntime;
#[tokio::test]
async fn capacity_capture_uses_original_rpc_pools_without_legacy_transport_owners() {
    use crate::query_execution::internal_result_cpu::InternalResultCpuOwner;
    use crate::workload::CoordinatorCapacityInputs;
    use novarocks_query::cpu::CoordinatorCpuExecutorConfig;
    use novarocks_workload_control::{WorkError, WorkloadConfig, WorkloadControl};
    use std::{
        num::NonZeroUsize,
        time::{Duration, Instant},
    };
    let data_runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let workload = WorkloadConfig::default();
    let mut control = WorkloadControl::try_new_counted(workload.clone()).unwrap();
    let config = CoordinatorCpuExecutorConfig::for_workers(NonZeroUsize::new(2).unwrap());
    let mut internal = InternalResultCpuOwner::try_new(config, &mut control.owner).unwrap();
    let inputs = CoordinatorCapacityInputs::new(config)
        .with_sources(&data_runtime)
        .unwrap();
    inputs
        .capture_sources(&workload, &internal.runtime())
        .unwrap();
    let wrong_pool = CoordinatorCapacityInputs::new(CoordinatorCpuExecutorConfig::new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
    ));
    let pool_refused = matches!(
        wrong_pool.capture_sources(&workload, &internal.runtime()),
        Err(WorkError::InvalidConfig(
            "coordinator actual source configuration"
        ))
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    internal.shutdown_until(deadline).await.unwrap();
    control.owner.close_admission();
    control.owner.shutdown().unwrap_or_else(|failure| {
        panic!(
            "empty capacity-capture workload did not close: {}",
            failure.error()
        )
    });
    assert_eq!(
        inputs.rpc.unwrap().transport,
        data_runtime.transport_budget()
    );
    assert!(pool_refused);
}

#[tokio::test]
async fn only_the_original_role_can_close_and_drain_connection_jobs() {
    let mut original = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let mut projection = original.clone();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    assert!(projection.drain_original_rpc_until(deadline).await.is_err());
    original.drain_original_rpc_until(deadline).await.unwrap();
    original.drain_original_rpc_until(deadline).await.unwrap();
    original
        .shutdown_connector_io_until(deadline)
        .await
        .unwrap();
}
