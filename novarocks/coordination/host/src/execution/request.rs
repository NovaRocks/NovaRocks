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

use super::{
    backend::*,
    logical_runtime::{LogicalRuntimeComposition, LogicalRuntimeInstall},
};
use crate::{
    delivery::{InternalComputationConsumer, ResultCapacity},
    execution_plan::ExecutionPlanFacts,
    memory::StatementMemoryControl,
};
use novarocks_coordination_types::{QueryExecutionError, QueryExecutionErrorKind};
use novarocks_logical_execution::start::LogicalFinishBoundary;
use std::sync::Arc;

/// The only issuer of plan-bound backend capabilities. No public operation
/// can separate a seed from the description that issued it.
pub struct BoundPlan<P> {
    description: Arc<P>,
    seed: BackendLogicalExecutionSeed,
}
impl<P: ExecutionPlanFacts + 'static> BoundPlan<P> {
    #[cfg(test)]
    pub(super) fn try_from_parts(
        description: P,
        seed: BackendLogicalExecutionSeed,
    ) -> Result<Self, BackendExecutionContractError> {
        if description.plan_identity() != seed.plan() {
            return Err(BackendExecutionContractError::ForeignLogicalSeedPlan);
        }
        Ok(Self {
            description: Arc::new(description),
            seed,
        })
    }
    pub fn bind(description: P, attempts: impl AttemptPreparationPort) -> Self {
        let seed = BackendLogicalExecutionSeed::issue(description.plan_identity(), attempts);
        Self {
            description: Arc::new(description),
            seed,
        }
    }
    pub fn description(&self) -> &P {
        &self.description
    }
    pub fn installer(&self) -> Option<Arc<dyn LogicalRuntimeInstall>> {
        self.seed.installer()
    }
    pub fn bind_runtime(&mut self, runtime: LogicalRuntimeComposition) {
        self.seed.bind_runtime(runtime)
    }
    pub fn into_execution(
        self,
        memory_control: Option<StatementMemoryControl>,
        internal_consumer: Option<Arc<dyn InternalComputationConsumer>>,
        result_capacity: Option<Box<dyn ResultCapacity>>,
    ) -> ExecutionRequest {
        ExecutionRequest {
            description: self.description,
            seed: self.seed,
            memory_control,
            internal_consumer,
            result_capacity,
        }
    }
}

pub struct ExecutionRequest {
    pub(super) memory_control: Option<StatementMemoryControl>,
    pub(super) description: Arc<dyn ExecutionPlanFacts>,
    pub(super) seed: BackendLogicalExecutionSeed,
    pub(super) internal_consumer: Option<Arc<dyn InternalComputationConsumer>>,
    pub(super) result_capacity: Option<Box<dyn ResultCapacity>>,
}

impl ExecutionRequest {
    pub(crate) fn validate_result_capacity(
        &self,
        scope: &novarocks_statement_context::deadlines::StatementContext,
    ) -> Result<(), QueryExecutionError> {
        if self
            .result_capacity
            .as_ref()
            .is_some_and(|capacity| !capacity.window_alias().belongs_to(scope.results()))
        {
            return Err(QueryExecutionError::new(
                QueryExecutionErrorKind::InvalidRequest,
                "logical execution result capacity belongs to a foreign work scope",
            ));
        }
        Ok(())
    }

    /// Checks registration before the supervisor may open Backend resources.
    pub(crate) fn validate_internal_consumer(&self) -> Result<(), QueryExecutionError> {
        let internal =
            self.description.finish_boundary() == LogicalFinishBoundary::ComputationReady;
        if internal != self.internal_consumer.is_some() {
            return Err(QueryExecutionError::new(
                QueryExecutionErrorKind::InvalidRequest,
                "the frozen finish boundary and internal consumer registration differ",
            ));
        }
        Ok(())
    }

    pub(crate) fn original_internal_consumer(
        &self,
    ) -> Option<Arc<dyn InternalComputationConsumer>> {
        self.internal_consumer.as_ref().map(Arc::clone)
    }

    pub(super) fn parts_match(&self) -> bool {
        self.description.plan_identity() == self.seed.plan()
    }
}
