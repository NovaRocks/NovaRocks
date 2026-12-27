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

//! Coordinator runtime configuration and facts from the original installed owners.
//!
//! Source identity and lifecycle readiness do not grant resource capacity.

use crate::query_execution::internal_result_cpu::InternalResultCpu;
use crate::rpc::data_runtime::CoordinatorDataRuntime;
use novarocks_query::cpu::CoordinatorCpuExecutorConfig;
use novarocks_query::statement_error::StatementError;
use novarocks_query_admission::AdmissionConfig;
use novarocks_rpc_codec::TransportBudget;

#[derive(Clone, Debug)]
pub struct CoordinatorCapacityInputs {
    cpu_capacity: CoordinatorCpuExecutorConfig,
    pub(crate) rpc: Option<ProcessCapacitySources>,
}
impl CoordinatorCapacityInputs {
    pub fn new(cpu_capacity: CoordinatorCpuExecutorConfig) -> Self {
        Self {
            cpu_capacity,
            rpc: None,
        }
    }
    pub const fn cpu_capacity(&self) -> CoordinatorCpuExecutorConfig {
        self.cpu_capacity
    }
    pub(crate) fn with_sources(
        mut self,
        rpc: &CoordinatorDataRuntime,
    ) -> Result<Self, StatementError> {
        self.rpc = Some(rpc.installed_runtime_sources()?);
        Ok(self)
    }
    pub(crate) fn validate_pool_declarations(
        &self,
        workload: &AdmissionConfig,
        cpu_capacity: CoordinatorCpuExecutorConfig,
    ) -> Result<(), StatementError> {
        workload.validate()?;
        if cpu_capacity != self.cpu_capacity {
            return Err(StatementError::InvalidConfig(
                "coordinator actual source configuration",
            ));
        }
        Ok(())
    }
    pub(crate) fn capture_sources(
        &self,
        workload: &AdmissionConfig,
        internal_cpu: &InternalResultCpu,
    ) -> Result<(), StatementError> {
        self.validate_pool_declarations(workload, internal_cpu.configured_capacity())?;
        #[cfg(not(test))]
        if self.rpc.is_none() {
            return Err(StatementError::NotReady);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct ProcessCapacitySources {
    pub(crate) transport: TransportBudget,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::NonZeroUsize;
    #[test]
    fn one_cpu_worker_has_one_physical_queue_position() {
        let config = CoordinatorCpuExecutorConfig::for_workers(NonZeroUsize::new(1).unwrap());
        let inputs = CoordinatorCapacityInputs::new(config);
        assert_eq!(inputs.cpu_capacity(), config);
        assert_eq!(inputs.cpu_capacity().queue_capacity().get(), 1);
    }
}
mod installation;
pub use installation::CoordinatorWorkloadCapacityProfile;
#[cfg(test)]
pub(crate) use installation::{original_owner_test_profile, original_owner_test_workload};
mod composition;
