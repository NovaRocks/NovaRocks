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

//! Attach the original query memory capabilities to an admitted Task.

#[derive(Clone)]
pub(crate) struct ScanSources {
    issuer: novarocks_worker::TaskScanSourceIssuer,
    memory_observation: Option<novarocks_memory::lane::LaneShards>,
    memory_context: Option<novarocks_memory::MemoryTrackingContext>,
}
pub(crate) fn run_connector_memory_step(
    context: &novarocks_memory::MemoryTrackingContext,
    step: &mut dyn FnMut() -> bool,
) -> Result<(), novarocks_connector_types::ConnectorError> {
    use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
    if context.run(step).map_err(|cause| {
        ConnectorError::from_domain(
            ConnectorErrorKind::Internal,
            novarocks_memory_failure::CoverageFailure(cause),
        )
    })? {
        check_connector_memory(context)?;
    }
    Ok(())
}

/// A confirmed query failure cannot be retried as an optional cache refusal.
pub(crate) fn check_connector_memory(
    context: &novarocks_memory::MemoryTrackingContext,
) -> Result<(), novarocks_connector_types::ConnectorError> {
    use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
    use novarocks_execution::runtime::task::ExecutionFailure;
    context.check_limit().map_err(|cause| {
        let failure = ExecutionFailure::task_memory_limit(context, cause);
        let detail = failure.safe_detail();
        ConnectorError::from_domain(ConnectorErrorKind::Interrupted, failure)
            .map_message(|_| detail.as_str().to_owned())
            .with_public_failure_detail()
    })
}

impl ScanSources {
    pub(crate) fn new(issuer: novarocks_worker::TaskScanSourceIssuer) -> Self {
        Self {
            issuer,
            memory_observation: None,
            memory_context: None,
        }
    }
    pub fn with_task_memory(
        mut self,
        binding: &novarocks_execution::runtime::query_memory::QueryMemoryBinding,
    ) -> Result<Self, novarocks_execution::runtime::query_memory::QueryMemoryBindingError> {
        if self.issuer.execution() != binding.execution() {
            return Err(novarocks_execution::runtime::query_memory::QueryMemoryBindingError::OwnerAttemptMismatch);
        }
        self.memory_observation = Some(binding.observation().clone());
        self.memory_context = Some(binding.memory_context().clone());
        Ok(self)
    }
    pub fn owns_split_queues(&self, key: novarocks_execution::connector::SplitQueueKey) -> bool {
        self.issuer.owns(key.execution_id(), key.task_key())
    }

    /// Worker supplies every identity component from its original Task record;
    /// the execution host supplies only the scan node from the compiled program.
    pub fn issue(
        &self,
        node_id: i32,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorScanBinding,
        novarocks_connector_types::ConnectorError,
    > {
        use novarocks_connector_api::connector::ConnectorScanBinding;
        use novarocks_connector_api::connector::read_stack::{
            ConnectorWorkDelivery, ConnectorWorkObservation,
        };
        let range = self.issuer.issue(node_id)?;
        let observation = self
            .memory_observation
            .clone()
            .map_or_else(ConnectorWorkObservation::default, |owner| {
                ConnectorWorkObservation::new(move |step| owner.run(step))
            });
        let delivery =
            self.memory_context
                .clone()
                .map_or_else(ConnectorWorkDelivery::default, |context| {
                    let allocation = context.clone();
                    ConnectorWorkDelivery::new(
                        move |step| run_connector_memory_step(&context, step),
                        move |_, step| run_connector_memory_step(&allocation, step),
                    )
                });
        Ok(ConnectorScanBinding::new(range, observation, delivery))
    }
}
