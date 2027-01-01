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

//! The original MV write retains analysis, Connector access and encoding until
//! every concrete creator actually exits. It creates no Root or query permit.

use super::{
    activation_cpu::{
        MvWriteActivationOriginal, MvWriteActivationOutput, MvWriteActivationRequest,
        MvWriteAnalysis, MvWriteConnectorNeeds, MvWriteFinishInput,
    },
    activation_preparation::MvWriteAnalysisPreparationInput,
    refresh_preparation::{
        async_original::{MvRefreshPreparationOriginal, MvRefreshPreparationOutput},
        io_gate::{MvRefreshPreparationIo, contract_error},
        turn_custody::{MvRefreshTurnCustody, MvTurnFailure},
    },
};
use crate::bindings::QueryTableBindingStore;
use crate::domain::application::MvApplicationError;
use crate::execution::write::PreparedMvWriteAssembly;
use novarocks_catalog::completion_facts::install_coordinator_fact_source;
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_query::completion_custody::CoordinatorCompletionCustody;
use novarocks_query::connector_read_facts::ConnectorReadError;
use novarocks_query::preparation::attempt_access::FrozenConnectorReadAccess;
use novarocks_query::statement_workers::WorkerRequirement;
use novarocks_query::{
    admitted_query_context::{QueryExecutionContext, QueryResultCapacityBinding},
    api::StatementBackendHealthFailure,
    preparation::{FinalPlanRuntimeAccess, FrozenReadAccess, ReadAccessSink},
};
use novarocks_table_write::write_session::ConnectorWriteSession;
use std::sync::Arc;

#[derive(Clone, Debug)]
pub(crate) enum MvWritePreparationFailure {
    Domain(MvApplicationError),
    Turn(MvTurnFailure),
    Connector(ConnectorReadError),
    Statistics(StatisticsSnapshotFailure),
    Health(StatementBackendHealthFailure),
}

pub struct MvWritePreparationCustody {
    turn: MvRefreshTurnCustody,
    io: Arc<MvRefreshPreparationIo>,
    connector: Arc<CoordinatorCompletionCustody>,
    owners: super::MvWriteReads,
    capacity: QueryResultCapacityBinding,
    kernel: super::MvWritePlanning,
    execution: QueryExecutionContext,
    options: novarocks_execution_types::query_options::QueryOptions,
    context: ConnectorRequestContext,
    session: Arc<ConnectorWriteSession>,
    bindings: Option<Arc<QueryTableBindingStore>>,
    prepared_response: Option<Result<MvRefreshPreparationOutput, MvApplicationError>>,
    phase_response: Option<Result<MvWriteActivationOutput, MvApplicationError>>,
    analyzed: Option<MvWriteAnalysis>,
    finish_failure: Option<MvApplicationError>,
    connector_needs: Option<MvWriteConnectorNeeds>,
    statistics: Option<QueryStatisticsContext>,
    sink: Option<ReadAccessSink<FrozenConnectorReadAccess>>,
    facts: Option<Vec<novarocks_sql::compiler::ConnectorReadFact>>,
    access: Option<FinalPlanRuntimeAccess<FrozenConnectorReadAccess>>,
    returned_access: Option<Vec<FrozenReadAccess<FrozenConnectorReadAccess>>>,
    assembly: Option<PreparedMvWriteAssembly>,
    failure: Option<MvWritePreparationFailure>,
    started: bool,
    assembly_ready: bool,
}
impl MvWritePreparationCustody {
    /// The exact session was already received by WriteBeginReceiving. The
    /// target facts are preparation facts, never a fresh Current attestation.
    pub(crate) fn new(
        input: MvWriteAnalysisPreparationInput,
        io: Arc<MvRefreshPreparationIo>,
        mut turn: MvRefreshTurnCustody,
        owners: super::MvWriteReads,
        capacity: QueryResultCapacityBinding,
        options: novarocks_execution_types::query_options::QueryOptions,
    ) -> Self {
        let kernel = input.kernel.clone();
        let execution = input.execution.clone();
        let context = input.context.clone();
        let session = input.session.clone();
        let original = MvRefreshPreparationOriginal::for_write_analysis(input, io.clone());
        assert!(
            turn.install_preparation(original).is_ok(),
            "original MV write receives one empty preparation turn"
        );
        Self {
            turn,
            io,
            connector: CoordinatorCompletionCustody::new(),
            owners,
            capacity,
            kernel,
            execution,
            options,
            context,
            session,
            bindings: None,
            prepared_response: None,
            phase_response: None,
            analyzed: None,
            finish_failure: None,
            connector_needs: None,
            statistics: None,
            sink: None,
            facts: None,
            access: None,
            returned_access: None,
            assembly: None,
            failure: None,
            started: false,
            assembly_ready: false,
        }
    }
    /// This future only borrows the original custody stored in its Action.
    /// Failure is received here before its Product observer can be notified.
    pub(crate) async fn prepare(&mut self) -> Result<(), MvWritePreparationFailure> {
        assert!(
            !self.started,
            "one original MV write preparation invocation"
        );
        self.started = true;
        let result = self.prepare_original().await;
        if let Err(failure) = &result {
            self.failure = Some(failure.clone());
        }
        result
    }
    async fn drive(&mut self) -> Result<(), MvWritePreparationFailure> {
        std::future::poll_fn(|cx| self.turn.poll_ready(cx))
            .await
            .map_err(MvWritePreparationFailure::Turn)
    }
    fn retire_transferred(&mut self) -> Result<(), MvWritePreparationFailure> {
        self.turn
            .retire_transferred()
            .map_err(|error| MvWritePreparationFailure::Domain(contract_error(error)))
    }
    fn install_phase(&mut self, request: MvWriteActivationRequest) {
        let original = MvWriteActivationOriginal::planning(request, self.execution.cancellation());
        assert!(
            self.turn.install_activation(original).is_ok(),
            "preceding original MV phase transferred before its successor"
        );
    }
    async fn receive_phase(&mut self) -> Result<(), MvWritePreparationFailure> {
        self.drive().await?;
        self.turn
            .activation_original()
            .take_output_in(&mut self.phase_response)
            .map_err(|error| MvWritePreparationFailure::Domain(contract_error(error)))?;
        Ok(())
    }
    async fn prepare_original(&mut self) -> Result<(), MvWritePreparationFailure> {
        use MvWritePreparationFailure as F;
        self.drive().await?;
        assert!(
            self.turn
                .preparation_original()
                .take_result_in(&mut self.prepared_response)
        );
        let prepared = match self
            .prepared_response
            .take()
            .expect("same original MV reader result")
        {
            Ok(MvRefreshPreparationOutput::WriteAnalysis(prepared)) => *prepared,
            Err(error) => return Err(F::Domain(error)),
            _ => {
                return Err(F::Domain(contract_error(
                    "MV analysis received another reader family",
                )));
            }
        };
        self.bindings = Some(prepared.bindings);
        self.retire_transferred()?;
        let workers = self
            .execution
            .workers()
            .ready(WorkerRequirement::Configured)
            .await
            .map_err(|error| F::Domain(MvApplicationError::from_worker_wait(error)))?;
        let cancellation = self.execution.cancellation().clone();
        cancellation
            .within_planning_limit(self.plan_original(prepared.analysis, workers), |error| {
                F::Domain(MvApplicationError::from_compile(error))
            })
            .await
    }
    /// Plan the refresh from its first compiler phase to the write assembly.
    async fn plan_original(
        &mut self,
        analysis: super::activation_cpu::MvWriteAnalysisInput,
        workers: std::num::NonZeroU32,
    ) -> Result<(), MvWritePreparationFailure> {
        use MvWritePreparationFailure as F;
        self.install_phase(MvWriteActivationRequest::Analyze(Some(analysis)));
        self.receive_phase().await?;
        self.analyzed = Some(
            match self
                .phase_response
                .take()
                .expect("same original analysis receiver")
            {
                Ok(MvWriteActivationOutput::Analyzed(analyzed)) => *analyzed,
                Err(error) => return Err(F::Domain(error)),
                _ => {
                    return Err(F::Domain(contract_error(
                        "MV analysis returned a foreign phase",
                    )));
                }
            },
        );
        let control = novarocks_query::preparation::planning::sql_compile_control_from_execution(
            &self.execution,
        );
        self.retire_transferred()?;
        // The original analyzed graph stays in its Action's stable field
        // while the async observer reads the exact captured binding set.
        self.statistics = Some(
            QueryStatisticsContext::from_statistics_resolver_with_bindings_async_typed(
                &self.kernel.statistics,
                self.bindings.as_ref().unwrap().clone(),
                &self.context,
            )
            .await
            .map_err(F::Statistics)?,
        );
        let delta_volumes =
            super::refresh_cost::prepared_delta_volumes(self.bindings.as_ref().unwrap())
                .map_err(|error| F::Domain(contract_error(error)))?;
        let statistics = self
            .statistics
            .as_ref()
            .unwrap()
            .snapshot()
            .clone()
            .with_mv_scan_volumes(delta_volumes)
            .map_err(|error| F::Domain(contract_error(error)))?;
        let analysis = self.analyzed.take();
        self.install_phase(MvWriteActivationRequest::Optimize {
            analysis,
            statistics,
            workers: novarocks_sql::compiler::OptimizerWorkerCount::new(Some(workers)),
            control: control.clone(),
        });
        self.receive_phase().await?;
        self.connector_needs = Some(
            match self
                .phase_response
                .take()
                .expect("same original optimizer receiver")
            {
                Ok(MvWriteActivationOutput::ConnectorNeeds(needs)) => *needs,
                Err(error) => return Err(F::Domain(error)),
                _ => {
                    return Err(F::Domain(contract_error(
                        "MV optimizer returned a foreign phase",
                    )));
                }
            },
        );
        self.retire_transferred()?;
        let scope = novarocks_query::read_catalog::StatementFactScope::governed_read_io(
            self.execution.view_owners(),
            self.bindings.as_ref().unwrap().clone(),
            self.context.clone(),
            None,
            self.capacity.scope(),
            self.capacity.clone(),
        )
        .map_err(|error| F::Turn(MvTurnFailure::Admission(error)))?;
        install_coordinator_fact_source(
            &self.connector,
            self.owners.clone(),
            scope.with_snapshot_planning_owned(
                control.clone(),
                self.execution.cancellation().clone(),
            ),
            novarocks_query::preparation::request::connector_session(&self.context)
                .map_err(|error| F::Domain(contract_error(error)))?,
            Arc::clone(self.execution.session_property_inputs()),
        )
        .map_err(|error| F::Domain(contract_error(error)))?;
        self.sink = Some(ReadAccessSink::new());
        self.facts = Some(
            self.connector
                .resolve_connector_reads_typed(
                    &self.connector_needs.as_ref().unwrap().needs,
                    self.sink.as_ref().unwrap(),
                )
                .await
                .map_err(F::Connector)?,
        );
        if let super::activation_cpu::MvWriteContinuation::First(completion) =
            &self.connector_needs.as_ref().unwrap().continuation
            && !completion.system_table_needs().is_empty()
        {
            let snapshots = self
                .connector
                .resolve_write_snapshots(completion.system_table_needs())
                .await
                .map_err(|error| F::Domain(MvApplicationError::from_compile(error)))?;
            let needs = self.connector_needs.take().map(Box::new);
            self.install_phase(MvWriteActivationRequest::InstallSnapshots {
                needs,
                facts: Some(snapshots.into_boxed_slice()),
                control: control.clone(),
            });
            self.receive_phase().await?;
            self.connector_needs = Some(
                match self
                    .phase_response
                    .take()
                    .expect("same original snapshot receiver")
                {
                    Ok(MvWriteActivationOutput::ConnectorNeeds(needs)) => *needs,
                    Err(error) => return Err(F::Domain(error)),
                    _ => {
                        return Err(F::Domain(contract_error(
                            "MV snapshot installation returned a foreign phase",
                        )));
                    }
                },
            );
            self.retire_transferred()?;
        }
        self.bindings
            .as_ref()
            .unwrap()
            .seal_catalog_observations()
            .await;
        self.connector.close().await.map_err(F::Health)?;
        let sink = self.sink.take().expect("same original read access sink");
        self.access = Some(match sink.try_into_access() {
            Ok(access) => access,
            Err((error, returned)) => {
                self.returned_access = Some(returned);
                return Err(F::Domain(contract_error(error.to_string())));
            }
        });
        let needs = self
            .connector_needs
            .take()
            .expect("same original MV continuation");
        let facts = self.facts.take();
        let access = self.access.take();
        self.install_phase(MvWriteActivationRequest::Finish(MvWriteFinishInput {
            statement: novarocks_query::preparation::physical_encoding::StatementEncoding::new(
                self.capacity.clone(),
                self.execution.execution_policy(),
            ),
            continuation: Some(needs.continuation),
            facts,
            access,
            session: self.session.clone(),
            carrier: self.kernel.carrier.clone(),
            options: self.options.clone(),
            control,
        }));
        self.drive().await?;
        if self
            .turn
            .activation_original()
            .take_failure_in(&mut self.finish_failure)
            .map_err(|error| F::Domain(contract_error(error)))?
        {
            return Err(F::Domain(self.finish_failure.as_ref().unwrap().clone()));
        }
        self.turn
            .activation_original()
            .take_assembly_in(&mut self.assembly)
            .map_err(|error| F::Domain(contract_error(error)))?;
        self.retire_transferred()?;
        self.assembly_ready = true;
        let display = self
            .assembly
            .as_ref()
            .and_then(|plan| plan.plan_display().cloned());
        novarocks_query::preparation::access_checks::show_plan(
            &self.context,
            self.owners.connector_control.access_control(),
            display.as_ref(),
        )
        .await;
        Ok(())
    }
    /// Failure retains the same job, rejected access, session and raw health.
    /// It does not authorize abort/publication; those belong to the MV Action.
    pub(crate) async fn close(&mut self) -> Result<(), StatementBackendHealthFailure> {
        std::future::poll_fn(|cx| self.turn.poll_closed(cx)).await?;
        self.connector.close().await?;
        std::future::poll_fn(|cx| self.io.poll_closed(cx)).await?;
        if let Some(sink) = self.sink.take() {
            assert!(self.returned_access.is_none());
            self.returned_access = Some(sink.into_taken());
        }
        Ok(())
    }
    pub(crate) fn take_assembly_in(
        &mut self,
        destination: &mut Option<PreparedMvWriteAssembly>,
    ) -> Result<(), &'static str> {
        if destination.is_some()
            || !self.assembly_ready
            || self.failure.is_some()
            || self.assembly.is_none()
        {
            return Err("MV write preparation has no closed transferable assembly");
        }
        *destination = self.assembly.take();
        Ok(())
    }
}

use novarocks_query::preparation::statistics::{QueryStatisticsContext, StatisticsSnapshotFailure};
