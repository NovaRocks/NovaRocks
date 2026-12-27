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

use super::*;
use crate::query_execution::internal_result_cpu::InternalResultCpuOwner;
use novarocks_query::cancellation::deadlines::StatementService;
use std::{num::NonZeroUsize, time::Duration};

#[tokio::test]
async fn one_worker_installs_original_cpu_factory_without_a_topology_formula() {
    let blocking_config = CoordinatorCpuExecutorConfig::new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
    );
    let workload = original_owner_test_workload();
    let profile = original_owner_test_profile(blocking_config);
    let mut control = StatementService::new(workload.clone(), std::task::Waker::wake).unwrap();
    let mut cpu = InternalResultCpuOwner::try_new(blocking_config, &mut control).unwrap();
    let installation_ok = profile.capture_sources(&workload, &cpu.runtime()).is_ok();
    control.admission.close();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let cpu_exit = cpu.shutdown_until(deadline).await;

    assert!(installation_ok);
    assert!(cpu_exit.is_ok());
    control.assert_idle();
}

#[test]
fn changed_actual_workload_or_pool_configuration_is_refused() {
    let config = CoordinatorCpuExecutorConfig::new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
    );
    let profile = original_owner_test_profile(config);
    let mut changed = original_owner_test_workload();
    changed.query_concurrency_limit += 1;
    assert!(matches!(
        profile.validate_pool_declarations(&changed, config),
        Err(StatementError::Conflict)
    ));
    let other = CoordinatorCpuExecutorConfig::new(
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(1).unwrap(),
    );
    assert!(
        profile
            .validate_pool_declarations(&profile.workload, other)
            .is_err()
    );
}
