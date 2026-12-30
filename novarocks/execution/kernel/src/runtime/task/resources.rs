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

#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use std::sync::Arc;

use crate::exec::pipeline::operator::input_construction::ReceiverInputConstructionStopOwner;

use crate::runtime::exchange::{EndpointClose, ExchangeReceiveEndpoint};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum ResourceKind {
    Exchange,
}

impl ResourceKind {
    fn cleanup_failure_detail(self) -> &'static str {
        match self {
            Self::Exchange => "injected exchange registration cleanup failure",
        }
    }
}

#[derive(Debug)]
struct InjectedCleanupFailure(ResourceKind);
impl std::fmt::Display for InjectedCleanupFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0.cleanup_failure_detail())
    }
}
impl std::error::Error for InjectedCleanupFailure {}
impl novarocks_failure_types::FailureProjection for InjectedCleanupFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_failure_types::FailureFact::new(
            novarocks_failure_types::FailureClass::Invariant,
            super::ExecutionReason::InjectedCleanupFailure.reason(),
        )
    }
}

#[derive(Clone, Default)]
pub(crate) struct ResourceCleanupFaults {
    failed: std::collections::BTreeSet<ResourceKind>,
}

#[allow(
    dead_code,
    reason = "Cleanup fault injection is retained for fragment lifecycle regression coverage."
)]
impl ResourceCleanupFaults {
    #[cfg(test)]
    pub(crate) fn with_failure(mut self, resource: ResourceKind) -> Self {
        self.failed.insert(resource);
        self
    }

    fn should_fail(&self, resource: ResourceKind) -> bool {
        self.failed.contains(&resource)
    }
}

/// The receive endpoints of one Task's inputs, closed by its execution job.
///
/// Dropping them unclosed stops them as a failure: nothing decided that their
/// Task ended normally.
pub struct TaskExchangeEndpoints {
    endpoints: Box<[Arc<ExchangeReceiveEndpoint>]>,
    /// Taken by the close.
    construction: Option<ReceiverInputConstructionStopOwner>,
}

impl TaskExchangeEndpoints {
    pub(crate) fn new(
        endpoints: Vec<Arc<ExchangeReceiveEndpoint>>,
        construction: ReceiverInputConstructionStopOwner,
    ) -> Self {
        Self {
            endpoints: endpoints.into_boxed_slice(),
            construction: Some(construction),
        }
    }

    pub fn endpoints(&self) -> &[Arc<ExchangeReceiveEndpoint>] {
        &self.endpoints
    }

    /// Interrupt decoding on a failure or abort without closing the inputs.
    pub fn stop_construction(&self, cause: super::ExecutionFailure) {
        if let Some(construction) = &self.construction {
            construction.stop(cause);
        }
    }

    /// Close the inputs still held by the Task. The endpoint skips any
    /// queue already transferred to a retiring merge source. Destruction of
    /// all other queued data belongs in the job's blocking cleanup.
    pub fn close(mut self, how: EndpointClose) {
        self.shut(how);
    }

    fn shut(&mut self, how: EndpointClose) {
        for endpoint in std::mem::take(&mut self.endpoints) {
            endpoint.shut(how);
        }
        if let Some(construction) = self.construction.take() {
            drop(construction.close_after_ingress());
        }
    }
}

impl Drop for TaskExchangeEndpoints {
    fn drop(&mut self) {
        self.shut(EndpointClose::FailureStop);
    }
}

pub(crate) struct LocalTaskResources {
    exchange: Option<TaskExchangeEndpoints>,
    cleanup_faults: ResourceCleanupFaults,
    query_task: Option<crate::runtime::node_execution_resources::NodeExecutionTaskGuard>,
}

impl LocalTaskResources {
    pub(crate) fn new(cleanup_faults: ResourceCleanupFaults) -> Self {
        Self {
            exchange: None,
            cleanup_faults,
            query_task: None,
        }
    }

    pub(crate) fn hold_query_task(
        &mut self,
        guard: Option<crate::runtime::node_execution_resources::NodeExecutionTaskGuard>,
    ) {
        assert!(
            self.query_task.is_none(),
            "one original query Task resource guard"
        );
        self.query_task = guard;
    }

    pub(crate) fn hold_exchange(&mut self, endpoints: TaskExchangeEndpoints) {
        self.exchange = Some(endpoints);
    }

    pub(crate) fn take_exchange_endpoints(&mut self) -> Option<TaskExchangeEndpoints> {
        self.exchange.take()
    }

    /// The execution job owns every remaining resource. Endpoints it took are
    /// absent here; the job closes them itself.
    pub(crate) fn retire(&mut self, outcome: &super::LocalTaskOutcome) {
        use super::LocalTaskOutcome;
        if let Some(exchange) = self.exchange.take() {
            exchange.close(match outcome {
                LocalTaskOutcome::Failed(_) => EndpointClose::FailureStop,
                LocalTaskOutcome::Succeeded | LocalTaskOutcome::Cancelled { .. } => {
                    EndpointClose::Normal
                }
            });
        }
        drop(self.query_task.take());
    }

    pub(crate) fn rollback(&mut self) -> Vec<super::ExecutionFailure> {
        let mut diagnostics = Vec::new();
        if let Some(exchange) = self.exchange.take() {
            exchange.close(EndpointClose::FailureStop);
            if self.cleanup_faults.should_fail(ResourceKind::Exchange) {
                diagnostics.push(super::ExecutionFailure::from_domain(
                    InjectedCleanupFailure(ResourceKind::Exchange),
                ));
            }
        }
        diagnostics
    }
}

impl Drop for LocalTaskResources {
    fn drop(&mut self) {
        let _ = self.rollback();
    }
}

#[cfg(test)]
mod tests;
