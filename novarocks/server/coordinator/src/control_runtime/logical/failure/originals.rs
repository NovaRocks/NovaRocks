// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Private mechanical dispatch to the SAME installed application originals.
//! Implementations grant no work, identity, settlement or local-exit authority.
use novarocks_coordination_types::{
    AttemptActivationIdentity, MonotonicInstant, QueryExecutionError,
};
use novarocks_execution_types::QueryExecutionId;
use novarocks_logical_execution::{effect::BackendEffect, input::BackendFact};
use novarocks_query::{
    api::logical_runtime::LogicalFuture,
    coordination::executor::{BackendCleanupInventory, GovernanceExecutor, LogicalExecutors},
};
use std::{sync::Arc, time::Instant};

pub(in crate::control_runtime::logical) trait LogicalFailureOriginals:
    Send + Sync
{
    fn governance(&self) -> Arc<GovernanceExecutor>;
    fn begin_failure(&self, error: QueryExecutionError);
    fn fail_one_pending_request(&self) -> bool;
    fn computation_cut(
        &self,
        activation: AttemptActivationIdentity,
    ) -> Result<Option<novarocks_coordination_types::AttemptComputationCut>, QueryExecutionError>;
    fn cleanup_inventory(&self) -> Result<BackendCleanupInventory, QueryExecutionError>;
    fn original_cleanup_deadline(&self, deadline: MonotonicInstant) -> Instant;
    fn execute_backend(&self, effect: BackendEffect) -> LogicalFuture<'_, BackendFact>;
    fn close_registry_ingress_after_owner_failure(
        &self,
    ) -> LogicalFuture<'_, Result<(), QueryExecutionError>>;
    fn adopt_pending_activation_for_cleanup(
        &self,
    ) -> LogicalFuture<'_, Result<Option<AttemptActivationIdentity>, QueryExecutionError>>;
    fn converge_dormant_for_owner_failure(
        &self,
        execution: QueryExecutionId,
    ) -> LogicalFuture<'_, Result<(), QueryExecutionError>>;
    fn retire_adopted_dormant_for_cleanup(
        &self,
        activation: AttemptActivationIdentity,
    ) -> LogicalFuture<'_, Result<(), QueryExecutionError>>;
    fn close_original_body_for_cleanup(&self)
    -> LogicalFuture<'_, Result<(), QueryExecutionError>>;
}
impl LogicalFailureOriginals for LogicalExecutors {
    fn governance(&self) -> Arc<GovernanceExecutor> {
        self.governance.clone()
    }
    fn begin_failure(&self, error: QueryExecutionError) {
        if let Some(memory) = &self.memory {
            memory.supervised();
        }
        self.backend.record_owner_failure(error.clone());
        self.consumer.begin_supervised_failure(error.clone());
        self.relay.begin_supervised_failure(error);
        self.cancel.stop();
    }
    fn fail_one_pending_request(&self) -> bool {
        self.consumer.fail_one_supervised_request() || self.relay.fail_one_supervised_request()
    }
    fn computation_cut(
        &self,
        activation: AttemptActivationIdentity,
    ) -> Result<Option<novarocks_coordination_types::AttemptComputationCut>, QueryExecutionError>
    {
        let promised = self.consumer.original_ready_promise(activation)?;
        let recorded = self.backend.original_computation_ready(activation)?;
        if promised.zip(recorded).is_some_and(|(a, b)| a != b) {
            return Err(QueryExecutionError::new(
                novarocks_coordination_types::QueryExecutionErrorKind::Failed,
                "original Ready promise and recorded computation cut disagree",
            ));
        }
        Ok(promised
            .or(recorded)
            .map(|cut| novarocks_coordination_types::AttemptComputationCut {
                activation: cut.activation(),
                root: cut.root(),
                cut: cut.cut(),
                diagnostic_deadline: cut.diagnostic_deadline(),
                convergence_deadline: cut.convergence_deadline(),
                end: cut.end(),
            }))
    }
    fn cleanup_inventory(&self) -> Result<BackendCleanupInventory, QueryExecutionError> {
        self.backend.cleanup_inventory()
    }
    fn original_cleanup_deadline(&self, deadline: MonotonicInstant) -> Instant {
        self.backend.original_cleanup_deadline(deadline)
    }
    fn execute_backend(&self, effect: BackendEffect) -> LogicalFuture<'_, BackendFact> {
        self.backend.execute(effect)
    }
    fn close_registry_ingress_after_owner_failure(
        &self,
    ) -> LogicalFuture<'_, Result<(), QueryExecutionError>> {
        self.backend.close_registry_ingress_after_owner_failure()
    }
    fn adopt_pending_activation_for_cleanup(
        &self,
    ) -> LogicalFuture<'_, Result<Option<AttemptActivationIdentity>, QueryExecutionError>> {
        self.backend.adopt_pending_activation_for_cleanup()
    }
    fn converge_dormant_for_owner_failure(
        &self,
        execution: QueryExecutionId,
    ) -> LogicalFuture<'_, Result<(), QueryExecutionError>> {
        self.backend.converge_dormant_for_owner_failure(execution)
    }
    fn retire_adopted_dormant_for_cleanup(
        &self,
        activation: AttemptActivationIdentity,
    ) -> LogicalFuture<'_, Result<(), QueryExecutionError>> {
        self.backend.retire_adopted_dormant_for_cleanup(activation)
    }
    fn close_original_body_for_cleanup(
        &self,
    ) -> LogicalFuture<'_, Result<(), QueryExecutionError>> {
        self.backend.close_original_body_for_cleanup()
    }
}
