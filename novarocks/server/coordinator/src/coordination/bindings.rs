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

//! Assemble the coordination host with the original role-local resources.
use crate::{
    query_execution::lifecycle_diagnostics::CoordinatorLifecycleDiagnostics,
    query_reaper::QueryReaper,
    task_execution::{
        activation::release::BackendOriginals, blocking_io::ConnectorBlockingIoSupervisor,
        filters::Feedback, publish::Publications, send::SendEnv,
    },
};
use novarocks_attempt::effect::Publication;
use novarocks_coordination::{
    delivery::ComputationReadyToken, diagnostics::rollup::QueryLifecycleConvergenceSnapshot,
    runtime::ports::*, subscription::reader::Reader,
};
use novarocks_coordination_types::{AttemptActionId, ExecutionFailureInput};
use novarocks_execution_types::QueryExecutionId;
use novarocks_query::{query_control::StatementExecutionWriter, reclaim::QueryWorkKind};
use std::sync::Arc;

#[derive(Clone, Default)]
pub(crate) struct Coordinator;
// Design: ADR-0414 (docs/adr/ADR-0414-separate-coordination-from-statements-and-worker-execution.md)
impl Bindings for Coordinator {
    type Backend = SendEnv;
    type Sources = ConnectorBlockingIoSupervisor;
    type Feedback = Feedback;
    type Originals = BackendOriginals;
    type Statement = StatementExecutionWriter;
    type Publication = Publications;
    type Reaper = QueryReaper;
    type Lifecycle = CoordinatorLifecycleDiagnostics;
    #[cfg(novarocks_dev_controls)]
    type Memory = crate::preparation_diagnostics::StatementObservationOwner;
    #[cfg(novarocks_dev_controls)]
    type Control = crate::test_session::control_rpc::ControlRpc;
    fn read(backend: &SendEnv, reader: Reader) -> impl Future<Output = ()> + Send + 'static {
        novarocks_coordinator_rpc::subscription::reader::run(reader, (*backend.client).clone())
    }
}
impl Cleanup for QueryReaper {
    fn data(&self) -> novarocks_coordination_runtime::JobExecutor {
        self.data.clone()
    }
    fn monitor_cleanup(&self, query: Arc<str>, work: impl Future<Output = ()> + Send + 'static) {
        self.monitor(query, QueryWorkKind::LogicalCleanup, work);
    }
}
impl Lifecycle for CoordinatorLifecycleDiagnostics {
    fn observes(&self, id: QueryExecutionId) -> bool {
        self.observes(id)
    }
    fn publish(&self, snapshot: QueryLifecycleConvergenceSnapshot) {
        self.publish(snapshot)
    }
}
#[cfg(novarocks_dev_controls)]
impl MemoryObserver for crate::preparation_diagnostics::StatementObservationOwner {
    fn observe(&self, facts: &novarocks_logical_execution::facts::LogicalFacts<'_>) {
        if self.observed_memory_queries().contains(&facts.identity()) {
            crate::cluster_memory::observe_conclusion(facts);
        }
    }
}
#[cfg(novarocks_dev_controls)]
impl ControlObserver for crate::test_session::control_rpc::ControlRpc {
    fn panic_after_acceptance(&self, observation: &novarocks_attempt::input::OperationObservation) {
        self.panic_after_acceptance(observation)
    }
}
impl Publish<StatementExecutionWriter> for Publications {
    fn writer(&self) -> Option<&StatementExecutionWriter> {
        self.writer()
    }
    fn note_unobserved_attempt(&mut self) {
        self.note_unobserved_attempt()
    }
    fn register_computation_cut(
        &self,
        ready: ComputationReadyToken,
    ) -> Result<(), ExecutionFailureInput> {
        self.register_computation_cut(ready)
            .map_err(|e| e.preparation_input())
    }
    fn publish(&mut self, id: AttemptActionId, publication: &Publication) -> PublicationResult {
        let result = self.publish(id, publication);
        PublicationResult {
            fact: result.fact,
            cause: result
                .cause
                .map(|(key, error)| (key, error.preparation_input())),
        }
    }
}
