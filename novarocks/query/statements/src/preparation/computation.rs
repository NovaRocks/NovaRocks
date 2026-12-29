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

//! Keep first-attempt credentials and product registration on the original statement.
use super::artifact::{PreparedDistributedAttemptTemplate, TaskManifestBinding};
use super::contract::{DistributedQueryError, DistributedQueryErrorKind, ResolvedQueryOptions};
use super::credentials::{AttemptCredentialStorage, AttemptTerminalCredentialResolver};
use super::manifest_projection::StatementExecutionProjection;
use super::reservation::{QueryAttemptReservation, RoundCredentialLeaseSource};
use super::{ExecutionFinishBoundary, FrozenExecutionDescription};
use crate::api::{InternalComputationConsumer, QueryExecutionFuture, ReservedExecutionIdentity};
use crate::attempt_handoff::resources::AttemptHandoffOfferPort;
use crate::cancellation::deadlines::StatementContext;
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_execution_types::QueryExecutionId;
use std::sync::{Arc, Mutex};

/// Register the manifest before any writer creation. This weak route carries
/// neither the session's publication authority nor an extra lifetime pin.
pub trait WriteProduction: Send + Sync {
    fn catalog_properties(&self) -> &novarocks_connector_types::CatalogProperties;
    fn register_manifest_productions(
        &self,
        manifest: &TaskManifestBinding,
        scope: &StatementContext,
        rewritten_target: Option<
            &novarocks_connector_api::connector::read_stack::runtime::ConnectorRewrittenTargetFact,
        >,
    ) -> Result<(), novarocks_connector_types::ConnectorError>;
}
/// Fixed fields inside the statement's existing stable action. These are
/// original QA inputs/results, not another execution identity or task owner.
#[derive(Default)]
pub struct OriginalComputationStart {
    pub memory_control: Option<crate::session_control::StatementMemoryControl>,
    pub reservation: Option<ReservedExecutionIdentity>,
    pub request: Option<crate::api::QueryExecutionRequest>,
    pub input: Option<crate::api::OriginalLogicalStartInput>,
    pub ready: Option<QueryExecutionFuture>,
    pub exit: Option<crate::api::LogicalExecutionExitObserver>,
    statement_execution: Option<StatementExecutionProjection>,
    pub decision: Option<Arc<crate::cancellation::StatementDecision>>,
    pub operation_identity: Option<novarocks_connector_types::OperationIdentity>,
    auxiliary: bool,
}

impl OriginalComputationStart {
    #[cfg(any(test, feature = "test-support"))]
    pub fn bind_fixture_request(
        &self,
        request: crate::api::QueryExecutionRequest,
    ) -> crate::api::QueryExecutionRequest {
        request
            .with_statement_decision(self.decision.clone())
            .with_memory_control(self.memory_control.clone())
    }

    pub fn bind_statement_execution(
        &mut self,
        owner: &crate::session_control::GovernedActionContext<'_>,
    ) {
        if self.memory_control.is_none() {
            self.memory_control = owner.memory_control();
        }
        if self.decision.is_none() {
            self.decision = owner.decision().cloned();
        }
        // The caller has its workers and hands over the computation right after
        // this. Optional details below may be absent.
        if let Some(statement) = &self.decision {
            statement.progress.start_scheduling();
        }
        // The optional diagnostic writer does not establish a caller identity.
        if self.operation_identity.is_none() {
            self.operation_identity = owner
                .statement_connector_identity()
                .map(novarocks_connector_types::OperationIdentity::Statement);
        }
        if self.statement_execution.is_none()
            && let Some(writer) = owner.statement_execution_writer()
        {
            let retention = owner
                .result_window_alias()
                .filter(|retention| retention.belongs_to(owner.scope().results()));
            self.statement_execution = Some(StatementExecutionProjection {
                writer,
                output: !self.auxiliary,
                retention,
            });
        }
    }

    pub fn use_as_auxiliary(&mut self) {
        debug_assert!(self.statement_execution.is_none());
        self.auxiliary = true;
    }

    /// Output and auxiliary computations share the original statement totals,
    /// including when no client execution details can be retained.
    pub fn statement_usage(&self) -> Option<crate::statement_usage::StatementUsageWriter> {
        self.decision
            .as_ref()
            .map(|decision| decision.usage_writer())
    }

    pub fn statement_execution(&self) -> Option<StatementExecutionProjection> {
        self.statement_execution.clone()
    }
}

/// Original first-attempt ownership established before domain preparation.
/// Credentials remain FA-owned; the QA token is moved unchanged into start.
pub struct InitialComputationReservation {
    reserved: Option<ReservedExecutionIdentity>,
    credentials: Arc<InitialComputationCredentials>,
}

impl InitialComputationReservation {
    pub fn new(reserved: ReservedExecutionIdentity) -> Result<Self, DistributedQueryError> {
        let reservation = QueryAttemptReservation::from_reserved(&reserved)?;
        let terminal = reservation.terminal_storage_resolver();
        Ok(Self {
            credentials: Arc::new(InitialComputationCredentials {
                execution: reserved.execution(),
                reservation: Mutex::new(Some(reservation)),
                terminal,
                write_production_session: Mutex::new(None),
            }),
            reserved: Some(reserved),
        })
    }

    pub fn credentials(&self) -> Arc<InitialComputationCredentials> {
        Arc::clone(&self.credentials)
    }

    fn into_start_parts(
        mut self,
    ) -> (
        ReservedExecutionIdentity,
        Arc<InitialComputationCredentials>,
    ) {
        let reserved = self.reserved.take().expect("one initial QA reservation");
        (reserved, Arc::clone(&self.credentials))
    }

    /// Test recipes move the SAME already issued QA token and its credential
    /// author into the existing installation assembly, with no second reserve.
    #[cfg(all(any(test, feature = "test-support"), novarocks_dev_controls))]
    pub fn into_start_parts_for_fixture(
        self,
    ) -> (
        ReservedExecutionIdentity,
        Arc<InitialComputationCredentials>,
    ) {
        self.into_start_parts()
    }

    pub fn connector_request_context(
        &self,
        context: ConnectorRequestContext,
        #[cfg(novarocks_dev_controls)] nomination: Option<
            &Arc<novarocks_dev_controls::target_binding::StatementWorkNomination>,
        >,
    ) -> Result<ConnectorRequestContext, DistributedQueryError> {
        let reservation = self
            .credentials
            .reservation
            .lock()
            .expect("initial credential reservation");
        reservation
            .as_ref()
            .ok_or_else(|| {
                initial_credential_error(
                    "initial computation credentials no longer authorize preparation",
                )
            })?
            .connector_request_context(
                context,
                #[cfg(novarocks_dev_controls)]
                nomination,
            )
            .map_err(initial_credential_error)
    }
}

impl Drop for InitialComputationReservation {
    fn drop(&mut self) {
        if self.reserved.is_some() {
            // An attachment takes the token first and disarms this fallback.
            // The statement's stable owner still retains terminal material.
            let _ = self.credentials.seal_for_terminal();
        }
    }
}

/// One exact reservation plus the same strong terminal resolver. Holding this
/// Arc grants neither a second start nor the right to create another collector.
pub struct InitialComputationCredentials {
    execution: QueryExecutionId,
    reservation: Mutex<Option<QueryAttemptReservation>>,
    terminal: Arc<AttemptTerminalCredentialResolver>,
    write_production_session: Mutex<Option<std::sync::Weak<dyn WriteProduction>>>,
}

impl InitialComputationCredentials {
    pub fn bind_write_production_session<S: WriteProduction + 'static>(
        &self,
        session: &Arc<S>,
    ) -> Result<(), &'static str> {
        let incoming = Arc::downgrade(session);
        let incoming: std::sync::Weak<dyn WriteProduction> = incoming;
        let mut route = self
            .write_production_session
            .lock()
            .map_err(|_| "write production route is poisoned")?;
        match route.as_ref() {
            Some(original) if !std::sync::Weak::ptr_eq(original, &incoming) => {
                Err("initial write production session changed")
            }
            Some(_) => Ok(()),
            None => {
                *route = Some(incoming);
                Ok(())
            }
        }
    }
    pub fn bound_to<S: WriteProduction + 'static>(&self, session: &Arc<S>) -> bool {
        let expected = Arc::downgrade(session);
        let expected: std::sync::Weak<dyn WriteProduction> = expected;
        self.write_production_session()
            .is_some_and(|actual| actual.ptr_eq(&expected))
    }

    pub fn write_production_session(&self) -> Option<std::sync::Weak<dyn WriteProduction>> {
        self.write_production_session.lock().ok()?.clone()
    }
    pub const fn execution(&self) -> QueryExecutionId {
        self.execution
    }

    pub fn terminal_storage_resolver(&self) -> Arc<AttemptTerminalCredentialResolver> {
        Arc::clone(&self.terminal)
    }

    pub fn verify_storage(
        &self,
        storage: &Arc<AttemptCredentialStorage>,
    ) -> Result<(), DistributedQueryError> {
        self.terminal.verify_storage(self.execution, storage)
    }

    /// The stable statement owner calls this on failure/cancellation, including
    /// a start rejected before consumes the original reservation.
    pub fn seal_for_terminal(&self) -> Result<(), DistributedQueryError> {
        let abandoned = self
            .reservation
            .lock()
            .expect("initial credential reservation")
            .take();
        // Close the collection authority even when initialization already took
        // its reservation. Never drop that reservation under the slot mutex.
        let result = self.terminal.seal_for_terminal().map(|_| ());
        drop(abandoned);
        result
    }

    pub fn take_source(
        &self,
        execution: QueryExecutionId,
    ) -> Result<RoundCredentialLeaseSource, DistributedQueryError> {
        if execution != self.execution {
            return Err(initial_credential_error(
                "initial computation credentials belong to another execution",
            ));
        }
        let reservation = self
            .reservation
            .lock()
            .expect("initial credential reservation")
            .take()
            .ok_or_else(|| {
                initial_credential_error(
                    "initial computation credential reservation was consumed or retired",
                )
            })?;
        Ok(RoundCredentialLeaseSource::Reservation {
            reservation: Some(reservation),
            observed_collected: None,
        })
    }
}

fn initial_credential_error(detail: impl Into<String>) -> DistributedQueryError {
    DistributedQueryError::new(DistributedQueryErrorKind::ContractViolation, detail)
}

/// The diagnostic contract comes from the closed FA consumer constructor,
/// never from 's interpretation of a wire kind or public output mode.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ComputationDiagnostics {
    None,
    Profile,
}

/// Authenticate the original pair without consuming either input. A reserved
/// identity describes first-attempt custody, independently of external effects.
/// QA still checks the move-only token's issuing process when start takes it.
pub fn validate_initial_computation_start(
    description: &FrozenExecutionDescription,
    diagnostics: ComputationDiagnostics,
    credentials: Option<&Arc<InitialComputationCredentials>>,
    reservation: Option<&ReservedExecutionIdentity>,
) -> Result<(), &'static str> {
    match (credentials, reservation) {
        (None, None)
            if description.effect() == novarocks_coordination_types::ExecutionEffect::None =>
        {
            Ok(())
        }
        (Some(credentials), Some(reservation))
            if diagnostics == ComputationDiagnostics::None
                && credentials.execution() == reservation.execution() =>
        {
            Ok(())
        }
        _ => Err(
            "initial computation requires its matching original reserved execution without Profile diagnostics",
        ),
    }
}

/// One frozen computation and its registered application's exact handoff pair.
/// Domain payload/proof construction stays in the fixed FA consumer.
pub struct PreparedLogicalComputation {
    pub description: FrozenExecutionDescription,
    pub template: PreparedDistributedAttemptTemplate,
    pub options: Arc<ResolvedQueryOptions>,
    pub consumer: Arc<dyn InternalComputationConsumer>,
    pub handoffs: Arc<AttemptHandoffOfferPort>,
    pub diagnostics: ComputationDiagnostics,
    pub initial_credentials: Option<Arc<InitialComputationCredentials>>,
}

#[cfg(all(any(test, feature = "test-support"), novarocks_dev_controls))]
impl PreparedLogicalComputation {
    /// Hold the original preparation before any remote effect.
    pub fn bind_for_preparation_test(
        self,
        attempts: impl crate::api::AttemptPreparationPort,
        capacity: &crate::admitted_query_context::QueryResultCapacityBinding,
    ) -> Result<crate::api::QueryExecutionRequest, crate::api::QueryExecutionError> {
        Ok(
            crate::api::QueryExecutionRequest::bind(self.description, attempts)
                .with_result_capacity(capacity.clone())?
                .with_internal_consumer(self.consumer)?
                .with_logical_runtime(super::logical_execution_test_profile::uninstalled_runtime()),
        )
    }
}

fn validate_prepared_computation(
    description: &FrozenExecutionDescription,
    plan: novarocks_coordination::PlanSeal,
) -> Result<(), String> {
    if description.finish_boundary() != ExecutionFinishBoundary::ComputationReady
        || !description.matches_plan_seal(plan)
    {
        return Err(
            "internal computation does not match its frozen finish boundary or Compiled plan"
                .into(),
        );
    }
    Ok(())
}

/// Checked neutral pieces; the original template remains outside this value
/// until its Source's actual CPU exit and receiving transfer.
pub struct PreparedLogicalComputationParts {
    description: FrozenExecutionDescription,
    options: Arc<ResolvedQueryOptions>,
    consumer: Arc<dyn InternalComputationConsumer>,
    handoffs: Arc<AttemptHandoffOfferPort>,
    diagnostics: ComputationDiagnostics,
}
impl PreparedLogicalComputationParts {
    pub fn try_new(
        description: FrozenExecutionDescription,
        plan: novarocks_coordination::PlanSeal,
        options: Arc<ResolvedQueryOptions>,
        consumer: Arc<dyn InternalComputationConsumer>,
        handoffs: AttemptHandoffOfferPort,
        diagnostics: ComputationDiagnostics,
    ) -> Result<Self, String> {
        validate_prepared_computation(&description, plan)?;
        Ok(Self {
            description,
            options,
            consumer,
            handoffs: Arc::new(handoffs),
            diagnostics,
        })
    }
    pub fn move_in(
        parts: &mut Option<Self>,
        template: &mut Option<PreparedDistributedAttemptTemplate>,
        destination: &mut Option<PreparedLogicalComputation>,
    ) -> Result<(), String> {
        if destination.is_some() {
            return Err("computation receiver is occupied".into());
        }
        let original = parts
            .as_ref()
            .ok_or("checked computation parts are absent")?;
        let original_template = template
            .as_ref()
            .ok_or("original computation template is absent")?;
        validate_prepared_computation(
            &original.description,
            original_template.manifest_template().plan(),
        )?;
        let original = parts.take().unwrap();
        let template = template.take().unwrap();
        *destination = Some(PreparedLogicalComputation {
            description: original.description,
            template,
            options: original.options,
            consumer: original.consumer,
            handoffs: original.handoffs,
            diagnostics: original.diagnostics,
            initial_credentials: None,
        });
        Ok(())
    }
}

impl PreparedLogicalComputation {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        description: FrozenExecutionDescription,
        template: PreparedDistributedAttemptTemplate,
        options: Arc<ResolvedQueryOptions>,
        consumer: Arc<dyn InternalComputationConsumer>,
        handoffs: AttemptHandoffOfferPort,
        diagnostics: ComputationDiagnostics,
    ) -> Result<Self, String> {
        validate_prepared_computation(&description, template.manifest_template().plan())?;
        Ok(Self {
            description,
            template,
            options,
            consumer,
            handoffs: Arc::new(handoffs),
            diagnostics,
            initial_credentials: None,
        })
    }

    pub fn with_initial_reservation(
        mut self,
        initial: InitialComputationReservation,
    ) -> Result<(Self, ReservedExecutionIdentity), DistributedQueryError> {
        if self.diagnostics != ComputationDiagnostics::None || self.initial_credentials.is_some() {
            return Err(initial_credential_error(
                "initial computation credentials require one unbound computation without Profile diagnostics",
            ));
        }
        let (reserved, credentials) = initial.into_start_parts();
        self.initial_credentials = Some(credentials);
        Ok((self, reserved))
    }
}
