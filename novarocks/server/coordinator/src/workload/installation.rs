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

#[derive(Clone, Debug)]
pub struct CoordinatorWorkloadCapacityProfile {
    pub(super) inputs: CoordinatorCapacityInputs,
    pub(super) workload: WorkloadConfig,
    pub(super) transport_budget: Option<novarocks_coordinator_rpc::CoordinatorTaskTransportBudget>,
}
impl CoordinatorWorkloadCapacityProfile {
    pub(super) fn from_configuration(
        inputs: CoordinatorCapacityInputs,
        workload: &WorkloadConfig,
        transport_budget: Option<novarocks_coordinator_rpc::CoordinatorTaskTransportBudget>,
    ) -> Result<Self, WorkError> {
        workload.validate()?;
        inputs.validate_pool_declarations(workload, inputs.cpu_capacity())?;
        Ok(Self {
            inputs,
            workload: workload.clone(),
            transport_budget,
        })
    }
    pub const fn inputs(&self) -> &CoordinatorCapacityInputs {
        &self.inputs
    }
    pub(crate) fn with_sources(mut self, rpc: &CoordinatorDataRuntime) -> Result<Self, WorkError> {
        self.inputs = self.inputs.with_sources(rpc)?;
        if let Some(budget) = self.transport_budget {
            let source = self.inputs.rpc.as_ref().ok_or(WorkError::NotReady)?;
            if source.transport != budget.into_codec() {
                return Err(WorkError::InvalidConfig(
                    "coordinator actual backend source configuration",
                ));
            }
        }
        Ok(self)
    }
    pub(crate) fn validate_pool_declarations(
        &self,
        workload: &WorkloadConfig,
        blocking: CoordinatorCpuExecutorConfig,
    ) -> Result<(), WorkError> {
        if !self.matches_workload(workload) {
            return Err(WorkError::Conflict);
        }
        self.inputs.validate_pool_declarations(workload, blocking)
    }
    pub(crate) fn capture_sources(
        &self,
        workload: &WorkloadConfig,
        cpu: &InternalResultCpu,
    ) -> Result<(), WorkError> {
        self.validate_pool_declarations(workload, cpu.configured_capacity())?;
        self.inputs.capture_sources(workload, cpu)
    }
    fn matches_workload(&self, other: &WorkloadConfig) -> bool {
        self.workload == *other
    }
}

#[cfg(test)]
#[path = "installation_tests.rs"]
mod tests;
#[cfg(test)]
pub(crate) fn original_owner_test_workload() -> WorkloadConfig {
    WorkloadConfig {
        query_concurrency_limit: 1,
        ..WorkloadConfig::default()
    }
}
#[cfg(test)]
pub(crate) fn original_owner_test_profile(
    blocking: CoordinatorCpuExecutorConfig,
) -> CoordinatorWorkloadCapacityProfile {
    let workload = original_owner_test_workload();
    CoordinatorWorkloadCapacityProfile::from_configuration(
        CoordinatorCapacityInputs::new(blocking),
        &workload,
        None,
    )
    .unwrap()
}
