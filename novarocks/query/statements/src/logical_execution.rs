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

//! Fixed Coordinator launch boundary for client and internal logical execution.
//!
//! Design: ADR-0198 (docs/adr/ADR-0198-one-logical-execution-owner-for-every-distributed-intent.md).

/// Move-only plain SELECT handoff into the Query Application runtime.
///
/// The three fields originate in one semantic/finalization. Keeping
/// them private prevents callers from pairing an immutable description with a
/// different attempt template or resolved option set.
pub struct PreparedLogicalRead {
    description: crate::preparation::FrozenExecutionDescription,
    attempt_template: crate::preparation::artifact::PreparedDistributedAttemptTemplate,
    options: Arc<crate::preparation::contract::ResolvedQueryOptions>,
}

impl PreparedLogicalRead {
    pub fn new(
        description: crate::preparation::FrozenExecutionDescription,
        attempt_template: crate::preparation::artifact::PreparedDistributedAttemptTemplate,
        options: Arc<crate::preparation::contract::ResolvedQueryOptions>,
    ) -> Self {
        Self {
            description,
            attempt_template,
            options,
        }
    }

    pub fn validate_read_start(&self) -> Result<(), &'static str> {
        use crate::preparation::ExecutionFinishBoundary;
        use novarocks_coordination_types::ExecutionEffect;
        if self.description.finish_boundary() != ExecutionFinishBoundary::ClientEof
            || self.description.effect() != ExecutionEffect::None
            || !self
                .description
                .matches_plan_seal(self.attempt_template.manifest_template().plan())
        {
            return Err("ordinary Read has a foreign output, recovery, or plan seal");
        }
        Ok(())
    }
    pub fn row_carrier(
        &self,
    ) -> Result<novarocks_coordination::delivery::ResultRowCarrier, String> {
        self.description.row_carrier()
    }

    pub fn into_parts(
        self,
    ) -> (
        crate::preparation::FrozenExecutionDescription,
        crate::preparation::artifact::PreparedDistributedAttemptTemplate,
        Arc<crate::preparation::contract::ResolvedQueryOptions>,
    ) {
        (self.description, self.attempt_template, self.options)
    }
}

use crate::api::{QueryExecutionError, ReservedExecutionIdentity};
use crate::cancellation::deadlines::StatementContext;
pub use crate::preparation::computation::*;
use std::sync::Arc;
/// Production composition injects one implementation backed by the process
/// Query Application runtime. The SQL session transfers the complete prepared
/// carrier and the unique governed owner without learning RPC adapter parts.
pub trait LogicalExecutionLauncher: Send + Sync + 'static {
    fn reserve_identity(&self) -> Result<ReservedExecutionIdentity, QueryExecutionError>;

    /// Resolve evidence only through the process's already authorized journal.
    /// A neutral nomination cannot install an observer or keep one alive.
    #[cfg(novarocks_dev_controls)]
    fn resolve_statement_observation(
        &self,
        nomination: &novarocks_dev_controls::target_binding::StatementWorkNomination,
    ) -> Option<crate::preparation_diagnostics::StatementObservationHandle>;

    fn start_read_in(
        &self,
        read: &mut Option<PreparedLogicalRead>,
        owner: &mut Option<StatementContext>,
        capacity: &crate::admitted_query_context::QueryResultCapacityBinding,
        io: &Arc<crate::read_io::ReadMetadataIoSource>,
        original: &mut OriginalComputationStart,
        #[cfg(novarocks_dev_controls)] observation: Option<
            crate::preparation_diagnostics::StatementObservationHandle,
        >,
    ) -> Result<(), QueryExecutionError>;

    fn start_computation_in(
        &self,
        computation: &mut Option<PreparedLogicalComputation>,
        owner: &mut Option<StatementContext>,
        capacity: &crate::admitted_query_context::QueryResultCapacityBinding,
        io: &Arc<crate::io_admission::MetadataIoAdmission>,
        original: &mut OriginalComputationStart,
        #[cfg(novarocks_dev_controls)] observation: Option<
            crate::preparation_diagnostics::StatementObservationHandle,
        >,
    ) -> Result<(), QueryExecutionError>;
}

/// Bind a client identity only to diagnostics; the original runtime remains
/// the sole owner of reservations and activation.
pub fn trace_client_statement(
    inner: Arc<dyn LogicalExecutionLauncher>,
    client_query_id: crate::session_control::ClientQueryId,
) -> Arc<dyn LogicalExecutionLauncher> {
    Arc::new(ClientStatementExecutionTrace {
        inner,
        client_query_id,
    })
}

struct ClientStatementExecutionTrace {
    inner: Arc<dyn LogicalExecutionLauncher>,
    client_query_id: crate::session_control::ClientQueryId,
}

impl LogicalExecutionLauncher for ClientStatementExecutionTrace {
    fn reserve_identity(&self) -> Result<ReservedExecutionIdentity, QueryExecutionError> {
        let reserved = self.inner.reserve_identity()?;
        let execution = reserved.execution();
        tracing::info!(
            client_query_id = %self.client_query_id,
            query_id = %execution.query_id(),
            attempt_id = execution.attempt_id().get(),
            query_execution_id = ?execution,
            "Client statement logical execution reservation"
        );
        Ok(reserved)
    }

    #[cfg(novarocks_dev_controls)]
    fn resolve_statement_observation(
        &self,
        nomination: &novarocks_dev_controls::target_binding::StatementWorkNomination,
    ) -> Option<crate::preparation_diagnostics::StatementObservationHandle> {
        self.inner.resolve_statement_observation(nomination)
    }

    fn start_read_in(
        &self,
        read: &mut Option<PreparedLogicalRead>,
        owner: &mut Option<StatementContext>,
        capacity: &crate::admitted_query_context::QueryResultCapacityBinding,
        io: &Arc<crate::read_io::ReadMetadataIoSource>,
        original: &mut OriginalComputationStart,
        #[cfg(novarocks_dev_controls)] observation: Option<
            crate::preparation_diagnostics::StatementObservationHandle,
        >,
    ) -> Result<(), QueryExecutionError> {
        self.inner.start_read_in(
            read,
            owner,
            capacity,
            io,
            original,
            #[cfg(novarocks_dev_controls)]
            observation,
        )
    }

    fn start_computation_in(
        &self,
        computation: &mut Option<PreparedLogicalComputation>,
        owner: &mut Option<StatementContext>,
        capacity: &crate::admitted_query_context::QueryResultCapacityBinding,
        io: &Arc<crate::io_admission::MetadataIoAdmission>,
        original: &mut OriginalComputationStart,
        #[cfg(novarocks_dev_controls)] observation: Option<
            crate::preparation_diagnostics::StatementObservationHandle,
        >,
    ) -> Result<(), QueryExecutionError> {
        self.inner.start_computation_in(
            computation,
            owner,
            capacity,
            io,
            original,
            #[cfg(novarocks_dev_controls)]
            observation,
        )
    }
}
