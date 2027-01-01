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

//! Start the original logical execution after all statement input has been bound.
use crate::{
    admitted_query_context::QueryResultCapacityBinding,
    api::{
        AttemptPreparationPort, LogicalRuntimeComposition, QueryExecutionClient,
        QueryExecutionError, QueryExecutionRequest,
    },
    attempt_handoff::resources::AttemptHandoffReserveView,
    attempt_preparation::ProductionRootDelivery,
    cancellation::deadlines::StatementContext,
    execution_error::{ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason},
    logical_execution::{
        ComputationDiagnostics, InitialComputationCredentials, LogicalExecutionLauncher,
        PreparedLogicalComputation, PreparedLogicalRead, validate_initial_computation_start,
    },
    preparation::{
        activation::attempt_runtime_failure, artifact::PreparedDistributedAttemptTemplate,
        contract::ResolvedQueryOptions, manifest_projection::StatementExecutionProjection,
    },
    statement_usage::StatementUsageWriter,
};
use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
use std::sync::{Arc, Weak};

pub trait AttemptRuntime: Send + Sync + 'static {
    type Binding;
    fn logical_composition(
        &self,
    ) -> Result<(Self::Binding, LogicalRuntimeComposition), QueryExecutionError>;
    fn prepare(&self, launch: AttemptLaunch<Self::Binding>) -> impl AttemptPreparationPort;

    #[cfg(novarocks_dev_controls)]
    fn statement_observation(
        &self,
    ) -> Option<&Weak<crate::preparation_diagnostics::StatementObservationOwner>>;
    #[cfg(novarocks_dev_controls)]
    fn observations(
        &self,
    ) -> Option<&Arc<novarocks_dev_controls::observation_binding::ObservationBindings>>;
}

pub struct AttemptLaunch<B> {
    pub(crate) connector_session: Option<Arc<crate::sql::session::registry::SessionPropertyInputs>>,
    pub(crate) query_credentials: crate::session::StatementCredentials,
    pub template: PreparedDistributedAttemptTemplate,
    pub identity: novarocks_connector_types::OperationIdentity,
    pub logical_binding: B,
    pub statement: Option<StatementExecutionProjection>,
    pub usage: Option<StatementUsageWriter>,
    pub metadata_io: OriginalAttemptMetadataSource,
    pub options: Arc<ResolvedQueryOptions>,
    pub diagnostics: ComputationDiagnostics,
    pub initial_credentials: Option<Weak<InitialComputationCredentials>>,
    pub handoffs: Option<AttemptHandoffReserveView>,
    #[cfg(novarocks_dev_controls)]
    pub usage_observation: Option<UsageObservation>,
    #[cfg(novarocks_dev_controls)]
    pub observation: Option<crate::preparation_diagnostics::StatementObservationHandle>,
}
#[derive(Clone)]
pub struct StatementLauncher<R> {
    client: QueryExecutionClient,
    runtime: R,
}

#[cfg(novarocks_dev_controls)]
use crate::preparation_diagnostics::UsageObservation;

impl<R: AttemptRuntime> StatementLauncher<R> {
    #[cfg(novarocks_dev_controls)]
    fn observe_usage(
        &self,
        original: &crate::logical_execution::OriginalComputationStart,
    ) -> Option<UsageObservation> {
        let decision = original.decision.as_ref()?;
        let handle = self
            .runtime
            .statement_observation()?
            .upgrade()?
            .bound_statement(decision.token())?;
        let bindings = self.runtime.observations()?;
        bindings
            .observes_task_usage(&handle.nomination()?)
            .then(|| UsageObservation::new(handle, decision))
    }

    pub const fn new(client: QueryExecutionClient, runtime: R) -> Self {
        Self { client, runtime }
    }
}

impl<R: AttemptRuntime> LogicalExecutionLauncher for StatementLauncher<R> {
    #[cfg(novarocks_dev_controls)]
    fn resolve_statement_observation(
        &self,
        nomination: &novarocks_dev_controls::target_binding::StatementWorkNomination,
    ) -> Option<crate::preparation_diagnostics::StatementObservationHandle> {
        let owner = self
            .runtime
            .statement_observation()
            .and_then(std::sync::Weak::upgrade)?;
        owner.observation_for_nomination(nomination)
    }

    fn start_read_in(
        &self,
        read: &mut Option<PreparedLogicalRead>,
        owner: &mut Option<StatementContext>,
        capacity: &QueryResultCapacityBinding,
        io: &Arc<crate::read_io::ReadMetadataIoSource>,
        original: &mut crate::logical_execution::OriginalComputationStart,
        #[cfg(novarocks_dev_controls)] observation: Option<
            crate::preparation_diagnostics::StatementObservationHandle,
        >,
    ) -> Result<(), QueryExecutionError> {
        let refused = |detail: &'static str| {
            QueryExecutionError::from_execution(ExecutionFailureInput::new(
                QueryFailureReason::PreparationProtocol.failure_fact(),
                SafeDetail::truncating(detail),
                ExecutionFailureSite::Coordinator,
            ))
        };
        if original.ready.is_some() || original.exit.is_some() || original.reservation.is_some() {
            return Err(refused("ordinary Read start target is occupied"));
        }
        let work = owner
            .as_ref()
            .ok_or_else(|| refused("ordinary Read stage owner is absent"))?;
        if !capacity.window_alias().belongs_to(work.results()) {
            return Err(refused("ordinary Read window has a foreign stage"));
        }
        if original.input.is_none() && original.request.is_none() {
            let prepared = read
                .as_ref()
                .ok_or_else(|| refused("prepared Read is absent"))?;
            prepared.validate_read_start().map_err(refused)?;
            let carrier = prepared.row_carrier().map_err(|e| {
                attempt_runtime_failure(QueryFailureReason::PreparationProtocol, e)
                    .error()
                    .clone()
            })?;
            drop(ProductionRootDelivery::bind(
                carrier,
                Some(capacity.window_alias()),
            )?);
            let (logical_binding, composition) = self.runtime.logical_composition()?;
            let identity = original
                .operation_identity
                .clone()
                .ok_or_else(|| refused("Missing Read statement identity"))?;
            let (description, template, options) = read.take().unwrap().into_parts();
            let attempts = self.runtime.prepare(AttemptLaunch {
                connector_session: original
                    .decision
                    .as_ref()
                    .and_then(|d| d.connector_session()),
                query_credentials: original
                    .decision
                    .as_ref()
                    .map(|d| d.query_credentials())
                    .transpose()
                    .map_err(refused)?
                    .unwrap_or_default(),
                template,
                identity,
                logical_binding,
                statement: original.statement_execution(),
                usage: original.statement_usage(),
                #[cfg(novarocks_dev_controls)]
                usage_observation: self.observe_usage(original),
                metadata_io: OriginalAttemptMetadataSource::Read(Arc::downgrade(io)),
                options,
                diagnostics: ComputationDiagnostics::None,
                initial_credentials: None,
                handoffs: None,
                #[cfg(novarocks_dev_controls)]
                observation,
            });
            original.request = Some(
                QueryExecutionRequest::bind(description, attempts)
                    .with_memory_control(original.memory_control.clone())
                    .with_statement_decision(original.decision.clone())
                    .with_logical_runtime(composition)
                    .with_result_capacity(capacity.clone())?,
            );
        }
        if original.input.is_none() {
            let request = original
                .request
                .take()
                .ok_or_else(|| refused("ordinary Read request is absent"))?;
            match self.client.prepare_observed_start(request, None) {
                Ok(input) => original.input = Some(input),
                Err((error, request, reserved)) => {
                    original.request = Some(request);
                    original.reservation = reserved;
                    return Err(error);
                }
            }
        }
        self.client.start_observed_in(
            &mut original.input,
            owner,
            &mut original.ready,
            &mut original.exit,
        )
    }

    fn start_computation_in(
        &self,
        computation: &mut Option<PreparedLogicalComputation>,
        owner: &mut Option<StatementContext>,
        capacity: &QueryResultCapacityBinding,
        io: &Arc<crate::io_admission::MetadataIoAdmission>,
        original: &mut crate::logical_execution::OriginalComputationStart,
        #[cfg(novarocks_dev_controls)] observation: Option<
            crate::preparation_diagnostics::StatementObservationHandle,
        >,
    ) -> Result<(), QueryExecutionError> {
        let refused = |detail: &'static str| {
            QueryExecutionError::from_execution(ExecutionFailureInput::new(
                QueryFailureReason::PreparationProtocol.failure_fact(),
                SafeDetail::truncating(detail),
                ExecutionFailureSite::Coordinator,
            ))
        };
        if original.ready.is_some() || original.exit.is_some() {
            return Err(refused("computation start target is occupied"));
        }
        let work = owner
            .as_ref()
            .ok_or_else(|| refused("computation start owner is absent"))?;
        if !capacity.window_alias().belongs_to(work.results()) {
            return Err(refused(
                "logical execution result window belongs to a foreign scope",
            ));
        }
        let metadata = io.root_capacity().map_err(|error| {
            QueryExecutionError::from_execution(ExecutionFailureInput::new(
                error.failure_fact(),
                SafeDetail::truncating_display(format_args!(
                    "computation metadata source refused: {error}"
                )),
                ExecutionFailureSite::Coordinator,
            ))
        })?;
        if !metadata
            .window_alias()
            .belongs_to(capacity.scope().results())
        {
            return Err(refused("computation metadata belongs to another statement"));
        }
        if original.input.is_none() && original.request.is_none() {
            let prepared = computation
                .as_ref()
                .ok_or_else(|| refused("prepared computation is absent"))?;
            if prepared.description.finish_boundary()
                != crate::preparation::ExecutionFinishBoundary::ComputationReady
            {
                return Err(refused(
                    "observed computation has a foreign finish boundary",
                ));
            }
            // Validate both original inputs before moving caller-owned custody.
            validate_initial_computation_start(
                &prepared.description,
                prepared.diagnostics,
                prepared.initial_credentials.as_ref(),
                original.reservation.as_ref(),
            )
            .map_err(refused)?;
            if !prepared
                .description
                .matches_plan_seal(prepared.template.manifest_template().plan())
            {
                return Err(refused(
                    "prepared logical execution Template has a foreign plan seal",
                ));
            }
            let carrier = prepared.description.row_carrier().map_err(|error| {
                attempt_runtime_failure(QueryFailureReason::PreparationProtocol, error)
                    .error()
                    .clone()
            })?;
            let delivery = ProductionRootDelivery::bind(carrier, Some(capacity.window_alias()))?;
            drop(delivery);
            let (logical_binding, composition) = self.runtime.logical_composition()?;
            let identity = original
                .operation_identity
                .clone()
                .ok_or_else(|| refused("Missing computation statement identity"))?;
            let PreparedLogicalComputation {
                description,
                template,
                options,
                consumer,
                handoffs,
                diagnostics,
                initial_credentials,
            } = computation.take().unwrap();
            let attempts = self.runtime.prepare(AttemptLaunch {
                connector_session: original
                    .decision
                    .as_ref()
                    .and_then(|d| d.connector_session()),
                query_credentials: original
                    .decision
                    .as_ref()
                    .map(|d| d.query_credentials())
                    .transpose()
                    .map_err(refused)?
                    .unwrap_or_default(),
                template,
                identity,
                logical_binding,
                statement: original.statement_execution(),
                usage: original.statement_usage(),
                #[cfg(novarocks_dev_controls)]
                usage_observation: self.observe_usage(original),
                metadata_io: OriginalAttemptMetadataSource::Computation(Arc::downgrade(io)),
                options,
                diagnostics,
                initial_credentials: initial_credentials.map(|c| Arc::downgrade(&c)),
                handoffs: Some(handoffs.reserve_view()),
                #[cfg(novarocks_dev_controls)]
                observation,
            });
            // All fallible carrier checks ran while the original computation
            // and unique owner still occupied the caller's stable fields.
            let request = QueryExecutionRequest::bind(description, attempts)
                .with_memory_control(original.memory_control.clone())
                .with_statement_decision(original.decision.clone())
                .with_logical_runtime(composition)
                .with_result_capacity(capacity.clone())?
                .with_internal_consumer(consumer)?;
            original.request = Some(request);
        }
        if original.input.is_none() {
            let request = original
                .request
                .take()
                .ok_or_else(|| refused("original computation request is absent"))?;
            match self
                .client
                .prepare_observed_start(request, original.reservation.take())
            {
                Ok(input) => original.input = Some(input),
                Err((error, request, reserved)) => {
                    original.request = Some(request);
                    original.reservation = reserved;
                    return Err(error);
                }
            }
        }
        // The same fixed input, owner, response and exact-exit targets exist
        // before the first foreign notification. The caller finishes outside
        // every metadata lock; a callback panic cannot roll these moves back.
        self.client.start_observed_in(
            &mut original.input,
            owner,
            &mut original.ready,
            &mut original.exit,
        )
    }

    fn reserve_identity(
        &self,
    ) -> Result<crate::api::ReservedExecutionIdentity, QueryExecutionError> {
        self.client.reserve_identity()
    }
}

/// Both arms borrow an already-owned original action Source. The Internal
/// arm can project its existing positive Root for metadata CPU; the ordinary
/// Read arm retains its original lazy preparation and progress author.
#[derive(Clone)]
pub enum OriginalAttemptMetadataSource {
    Read(Weak<crate::read_io::ReadMetadataIoSource>),
    Computation(Weak<crate::io_admission::MetadataIoAdmission>),
}
