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

//! The original statement retains its Connector and owned catalog CPU outside
//! every borrowed compiler and close future. These are fixed source slots,
//! not execution authorities.

use crate::{
    connector_read_facts::CoordinatorConnectorReadFacts,
    planning_cpu::{CoordinatorPlanningCpuSource, CoordinatorQueryCompilerError},
    preparation::{QueryCompletionFactSource, attempt_access::FrozenConnectorReadAccess},
    sql::{
        catalog::SessionCatalogService,
        session::registry::{SessionPropertyInputs, SessionPropertyRegistry},
        trino_admission::TrinoShowAction,
    },
};
use novarocks_sql::{
    compiler::{SqlCompileError, SystemTableSnapshotFact, SystemTableSnapshotNeed},
    system_table::{StatementSystemRelation, SystemTableDeclaration},
};
use novarocks_sql_parser::ast;
use std::sync::Arc;
pub struct ShowInput {
    pub action: TrinoShowAction,
    pub source: Arc<str>,
    pub catalog: Option<String>,
    pub schema: Option<String>,
    pub properties: Arc<SessionPropertyRegistry>,
    pub catalogs: SessionCatalogService,
}

pub struct PreparedShowQuery {
    pub query: Box<ast::Query>,
    pub private_relation: Option<(StatementSystemRelation, Arc<SystemTableDeclaration>)>,
}

#[async_trait::async_trait]
pub trait SystemPlanning: Send + Sync {
    /// Authorize the public plan contents under the original statement caller.
    async fn check_plan_names(
        &self,
        names: &novarocks_sql::compiler::PlanNames,
    ) -> Result<(), SqlCompileError>;
    async fn prepare_show_query(
        &self,
        show: ShowInput,
        functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
        inputs: &SessionPropertyInputs,
    ) -> Result<PreparedShowQuery, CoordinatorQueryCompilerError>;
    async fn resolve_write_snapshots(
        &self,
        needs: &[SystemTableSnapshotNeed],
    ) -> Result<Vec<SystemTableSnapshotFact>, SqlCompileError>;
    fn local_health_failure(&self) -> Option<StatementBackendHealthFailure>;
    async fn close(&self) -> Result<(), StatementBackendHealthFailure>;
}

use crate::{
    api::StatementBackendHealthFailure,
    preparation::{
        AuthorizedCompletion, CompletedPlanWithAccess, FinalPlanCompletionDriver,
        FinalPlanCompletionFailure,
    },
};
use std::sync::Mutex;

type CompletionResult = Result<
    CompletedPlanWithAccess<FrozenConnectorReadAccess>,
    FinalPlanCompletionFailure<FrozenConnectorReadAccess>,
>;
type Facts = QueryCompletionFactSource<FrozenConnectorReadAccess>;
type RejectedCompletionSources = (
    Arc<Facts>,
    Arc<CoordinatorConnectorReadFacts>,
    Option<Arc<CoordinatorPlanningCpuSource>>,
    Arc<dyn SystemPlanning>,
);

#[derive(Default)]
struct ConnectorCompletionState {
    facts: Option<Arc<Facts>>,
    connector: Option<Arc<CoordinatorConnectorReadFacts>>,
    owned_catalog_cpu: Option<Arc<CoordinatorPlanningCpuSource>>,
    system: Option<Arc<dyn SystemPlanning>>,
    write_encoding: Option<Arc<CoordinatorPlanningCpuSource>>,
    connector_close_outcome: Option<Result<(), StatementBackendHealthFailure>>,
    outcome: Option<CompletionResult>,
    health: Option<StatementBackendHealthFailure>,
    joined: bool,
}

struct CompletionAccessBody {
    taken: Option<crate::preparation::ReadAccessSink<FrozenConnectorReadAccess>>,
}
struct CompletionAccessOriginal {
    body: Mutex<Option<CompletionAccessBody>>,
}
struct CompletionAccessLoan<'a> {
    original: &'a CompletionAccessOriginal,
    body: Option<CompletionAccessBody>,
}
impl CompletionAccessLoan<'_> {
    async fn seal(
        &mut self,
        bindings: &dyn crate::read_catalog::OriginalCatalog,
    ) -> crate::preparation::ReadAccessSink<FrozenConnectorReadAccess> {
        bindings.seal_catalog_observations().await;
        self.body
            .as_mut()
            .and_then(|body| body.taken.take())
            .expect("the same completion retains its read access")
    }
}
impl Drop for CompletionAccessLoan<'_> {
    fn drop(&mut self) {
        let mut target = self.original.body.lock().unwrap_or_else(|p| p.into_inner());
        assert!(target.is_none(), "one original completion access loan");
        *target = self.body.take();
    }
}
pub struct CoordinatorCompletionCustody {
    state: Mutex<ConnectorCompletionState>,
    access: CompletionAccessOriginal,
}
impl CoordinatorCompletionCustody {
    pub fn new() -> Arc<Self> {
        let owner = Arc::new(Self {
            state: Mutex::new(ConnectorCompletionState::default()),
            access: CompletionAccessOriginal {
                body: Mutex::new(Some(CompletionAccessBody { taken: None })),
            },
        });
        // Materialize the same platform mutex at the source constructor.
        drop(owner.state.lock().unwrap_or_else(|p| p.into_inner()));
        owner
    }
    pub fn install(
        &self,
        facts: Arc<Facts>,
        connector: Arc<CoordinatorConnectorReadFacts>,
        owned_catalog_cpu: Option<Arc<CoordinatorPlanningCpuSource>>,
        system: Arc<dyn SystemPlanning>,
    ) -> Result<(), RejectedCompletionSources> {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if state.facts.is_some()
            || state.connector.is_some()
            || state.owned_catalog_cpu.is_some()
            || state.system.is_some()
            || state.joined
        {
            return Err((facts, connector, owned_catalog_cpu, system));
        }
        state.facts = Some(facts);
        state.connector = Some(connector);
        state.owned_catalog_cpu = owned_catalog_cpu;
        state.system = Some(system);
        Ok(())
    }
    pub async fn prepare_show(
        &self,
        show: ShowInput,
        functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
        inputs: &crate::sql::session::registry::SessionPropertyInputs,
    ) -> Result<PreparedShowQuery, CoordinatorQueryCompilerError> {
        let system = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .system
            .clone()
            .ok_or_else(|| {
                CoordinatorQueryCompilerError::Engine(
                    "SHOW requires the original system relation source".into(),
                )
            })?;
        system.prepare_show_query(show, functions, inputs).await
    }

    /// Borrow the already installed catalog port; no second fact source is created.
    pub async fn resolve_catalog_relations(
        &self,
        needs: &[novarocks_sql::compiler::CatalogRelationNeed],
    ) -> Result<
        Vec<novarocks_sql::compiler::CatalogRelationFact>,
        novarocks_sql::compiler::SqlCompileError,
    > {
        use novarocks_sql::compiler::{SqlCompileError, SqlFactBatch, SqlNeedBatch};
        let batch = SqlNeedBatch::CatalogRelations(needs.to_vec().into_boxed_slice());
        match self.resolve_analysis_facts(batch).await? {
            SqlFactBatch::CatalogRelations(answer) => Ok(answer.into_vec()),
            _ => Err(SqlCompileError::Compilation(
                "completion catalog port returned another fact family".into(),
            )),
        }
    }

    pub async fn resolve_table_changes(
        &self,
        needs: Box<[novarocks_sql::compiler::TableChangesNeed]>,
    ) -> Result<
        Box<[novarocks_sql::compiler::TableChangesFact]>,
        novarocks_sql::compiler::SqlCompileError,
    > {
        use novarocks_sql::compiler::{SqlCompileError, SqlFactBatch, SqlNeedBatch};
        match self
            .resolve_analysis_facts(SqlNeedBatch::TableChanges(needs))
            .await?
        {
            SqlFactBatch::TableChanges(answer) => Ok(answer),
            _ => Err(SqlCompileError::Compilation(
                "completion table_changes port returned another fact family".into(),
            )),
        }
    }

    pub async fn check_relation_access(
        &self,
        relations: &[novarocks_sql::compiler::AccessRecord],
    ) -> Result<(), novarocks_sql::compiler::SqlCompileError> {
        self.analysis_facts()?
            .check_relation_access(relations)
            .await
    }

    pub async fn resolve_analysis_facts(
        &self,
        batch: novarocks_sql::compiler::SqlNeedBatch,
    ) -> Result<novarocks_sql::compiler::SqlFactBatch, novarocks_sql::compiler::SqlCompileError>
    {
        use crate::preparation::{ReadAccessSink, SqlCompletionFactSource};
        self.analysis_facts()?
            .resolve(&batch, &ReadAccessSink::new())
            .await
    }

    fn analysis_facts(&self) -> Result<Arc<Facts>, novarocks_sql::compiler::SqlCompileError> {
        use novarocks_sql::compiler::SqlCompileError;

        let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if state.joined || state.health.is_some() {
            return Err(SqlCompileError::Compilation(
                "completion fact source is closed or unhealthy".into(),
            ));
        }
        state.facts.clone().ok_or_else(|| {
            SqlCompileError::Compilation("completion fact source is not installed".into())
        })
    }

    /// The original statement retains this Connector across the borrowed wait.
    /// A failed or cancelled compiler borrow must still be closed by that owner.
    pub async fn resolve_connector_reads(
        &self,
        needs: &[novarocks_sql::compiler::ConnectorReadNeed],
        taken: &crate::preparation::ReadAccessSink<FrozenConnectorReadAccess>,
    ) -> Result<Vec<novarocks_sql::compiler::ConnectorReadFact>, String> {
        self.resolve_connector_reads_typed(needs, taken)
            .await
            .map_err(|error| error.to_string())
    }

    pub async fn resolve_connector_reads_typed(
        &self,
        needs: &[novarocks_sql::compiler::ConnectorReadNeed],
        taken: &crate::preparation::ReadAccessSink<FrozenConnectorReadAccess>,
    ) -> Result<
        Vec<novarocks_sql::compiler::ConnectorReadFact>,
        crate::connector_read_facts::ConnectorReadError,
    > {
        let connector = {
            let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(health) = &state.health {
                return Err(crate::connector_read_facts::ConnectorReadError::ActualExit(
                    health.clone(),
                ));
            }
            if state.joined {
                return Err("completion Connector source is closed or unhealthy".into());
            }
            state.connector.clone().ok_or_else(|| {
                crate::connector_read_facts::ConnectorReadError::Contract(
                    "completion Connector source is not installed".to_owned(),
                )
            })?
        };
        connector.resolve_connector_reads_typed(needs, taken).await
    }

    pub async fn resolve_write_snapshots(
        &self,
        needs: &[novarocks_sql::compiler::SystemTableSnapshotNeed],
    ) -> Result<
        Vec<novarocks_sql::compiler::SystemTableSnapshotFact>,
        novarocks_sql::compiler::SqlCompileError,
    > {
        let source = {
            let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if state.joined || state.health.is_some() {
                return Err(novarocks_sql::compiler::SqlCompileError::InvalidRequest(
                    "system snapshot custody is closed or unhealthy".into(),
                ));
            }
            state.system.clone().ok_or_else(|| {
                novarocks_sql::compiler::SqlCompileError::InvalidRequest(
                    "original system snapshot Source is absent".into(),
                )
            })?
        };
        source.resolve_write_snapshots(needs).await
    }

    pub fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        let (owned_catalog_cpu, system) = {
            let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(health) = &state.health {
                return Some(health.clone());
            }
            (state.owned_catalog_cpu.clone(), state.system.clone())
        };
        owned_catalog_cpu
            .and_then(|cpu| cpu.local_health_failure())
            .or_else(|| system.and_then(|source| source.local_health_failure()))
    }

    fn retain_health(&self, failure: StatementBackendHealthFailure) {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if state.health.is_none() {
            state.health = Some(failure);
        }
    }

    /// Bind the statement and check its access. Planning continues from the
    /// returned value. A business failure is settled here, closes the original
    /// sources and is read through `completed_error`.
    pub async fn bind_in(
        &self,
        request: novarocks_sql::compiler::SqlFinalPlanCompileRequest,
        scope: &crate::cancellation::deadlines::StatementContext,
        cpu: &dyn crate::preparation::SqlCompletionCpuPort,
        bindings: &dyn crate::read_catalog::OriginalCatalog,
    ) -> Result<Option<AuthorizedCompletion>, StatementBackendHealthFailure> {
        let driver = FinalPlanCompletionDriver::new(self.installed_facts());
        let mut loan = self.borrow_access();
        let body = loan.body.as_mut().expect("original completion access body");
        assert!(body.taken.is_none(), "one original completion invocation");
        body.taken = Some(crate::preparation::ReadAccessSink::new());
        let taken = body.taken.as_ref().unwrap();
        match driver.bind(request, scope, taken, cpu).await {
            Ok(Ok(authorized)) => Ok(Some(authorized)),
            Ok(Err(error)) => {
                drop(driver);
                self.settle_completion(loan, Err(error), bindings).await?;
                Ok(None)
            }
            Err(health) => Err(self.select_health(health)),
        }
    }

    /// End a successful analysis without resuming SQL or publishing a plan.
    /// The original owner releases unpaired access and closes its sources.
    pub(crate) async fn finish_analysis(
        &self,
        authorized: AuthorizedCompletion,
        bindings: &dyn crate::read_catalog::OriginalCatalog,
    ) -> Result<(), StatementBackendHealthFailure> {
        drop(authorized);
        self.close_description(self.borrow_access(), bindings).await
    }

    /// IO and validation have no runtime consumer for borrowed reads.
    async fn close_description(
        &self,
        mut loan: CompletionAccessLoan<'_>,
        bindings: &dyn crate::read_catalog::OriginalCatalog,
    ) -> Result<(), StatementBackendHealthFailure> {
        let taken = loan.seal(bindings).await;
        drop(taken.into_taken());
        drop(loan);
        self.close().await
    }

    /// Plan the authorized statement for `workers`, then close its original
    /// sources.
    /// No caller cancellation can detach the borrowed close from its holder.
    pub async fn plan_in(
        &self,
        authorized: AuthorizedCompletion,
        workers: novarocks_sql::compiler::OptimizerWorkerCount,
        scope: &crate::cancellation::deadlines::StatementContext,
        cpu: &dyn crate::preparation::SqlCompletionCpuPort,
        bindings: &dyn crate::read_catalog::OriginalCatalog,
    ) -> Result<(), StatementBackendHealthFailure> {
        let driver = FinalPlanCompletionDriver::new(self.installed_facts());
        let loan = self.borrow_access();
        let taken = loan
            .body
            .as_ref()
            .and_then(|body| body.taken.as_ref())
            .expect("the bound completion retains its read access");
        match driver.plan(authorized, workers, scope, taken, cpu).await {
            Ok(candidate) => {
                drop(driver);
                let display = candidate
                    .as_ref()
                    .ok()
                    .filter(|plan| plan.is_executed())
                    .and_then(|plan| plan.display().cloned());
                self.show_plan(display).await;
                self.settle_completion(loan, candidate, bindings).await
            }
            Err(health) => Err(self.select_health(health)),
        }
    }

    /// Let the statement detail describe this plan if the submitter can see
    /// every name in it. A refusal withholds the descriptions only.
    async fn show_plan(&self, display: Option<novarocks_sql::compiler::PlanDisplayDraft>) {
        let Some(display) = display else {
            return;
        };
        let Some(names) = display.names() else {
            return;
        };
        match self.check_plan_names(names).await {
            Ok(()) => display.allow(),
            Err(error) => tracing::debug!(%error, "Plan descriptions are withheld"),
        }
    }

    pub async fn check_plan_names(
        &self,
        names: &novarocks_sql::compiler::PlanNames,
    ) -> Result<(), SqlCompileError> {
        let system = self
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .system
            .clone()
            .ok_or_else(|| {
                SqlCompileError::InvalidRequest(
                    "plan display requires the original statement access source".into(),
                )
            })?;
        system.check_plan_names(names).await
    }

    pub(crate) async fn json_in(
        &self,
        authorized: AuthorizedCompletion,
        workers: novarocks_sql::compiler::OptimizerWorkerCount,
        scope: &crate::cancellation::deadlines::StatementContext,
        cpu: &dyn crate::preparation::SqlCompletionCpuPort,
        bindings: &dyn crate::read_catalog::OriginalCatalog,
    ) -> crate::preparation::SqlCompletionCpuResult<
        crate::preparation::CompletedPhysicalPlanCandidate,
    > {
        let driver = FinalPlanCompletionDriver::new(self.installed_facts());
        let loan = self.borrow_access();
        let taken = loan
            .body
            .as_ref()
            .and_then(|body| body.taken.as_ref())
            .expect("the bound JSON request retains its read access");
        let result = match authorized.for_distributed_json() {
            Err(e) => Err(e.into()),
            Ok(authorized) => match driver.plan(authorized, workers, scope, taken, cpu).await {
                Ok(Ok(candidate)) => {
                    let names = candidate
                        .display_annotations()
                        .iter()
                        .find_map(|a| a.plan_names());
                    match names {
                        Some(names) => self
                            .check_plan_names(names)
                            .await
                            .map(|()| candidate)
                            .map_err(Into::into),
                        None => Err(SqlCompileError::Compilation(
                            "Missing distributed EXPLAIN facts".into(),
                        )
                        .into()),
                    }
                }
                Ok(Err(error)) => Err(error),
                Err(health) => return Err(self.select_health(health)),
            },
        };
        drop(driver);
        self.close_description(loan, bindings).await?;
        Ok(result)
    }

    pub(crate) async fn io_in(
        &self,
        authorized: AuthorizedCompletion,
        workers: novarocks_sql::compiler::OptimizerWorkerCount,
        scope: &crate::cancellation::deadlines::StatementContext,
        cpu: &dyn crate::preparation::SqlCompletionCpuPort,
        bindings: &dyn crate::read_catalog::OriginalCatalog,
    ) -> crate::preparation::SqlCompletionCpuResult<Box<novarocks_sql::compiler::IoFacts>> {
        let driver = FinalPlanCompletionDriver::new(self.installed_facts());
        let loan = self.borrow_access();
        let taken = loan
            .body
            .as_ref()
            .and_then(|body| body.taken.as_ref())
            .expect("the bound IO request retains its read access");
        let result = match driver.plan_io(authorized, workers, scope, taken, cpu).await {
            Ok(Ok(io)) => self
                .check_plan_names(io.names())
                .await
                .map(|()| io)
                .map_err(Into::into),
            Ok(Err(error)) => Err(error),
            Err(health) => return Err(self.select_health(health)),
        };
        drop(driver);
        self.close_description(loan, bindings).await?;
        Ok(result)
    }

    fn installed_facts(&self) -> Arc<Facts> {
        let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        Arc::clone(state.facts.as_ref().expect("installed original facts"))
    }

    fn borrow_access(&self) -> CompletionAccessLoan<'_> {
        let body = self
            .access
            .body
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        CompletionAccessLoan {
            original: &self.access,
            body,
        }
    }

    fn select_health(
        &self,
        health: StatementBackendHealthFailure,
    ) -> StatementBackendHealthFailure {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        state.health.get_or_insert(health).clone()
    }

    async fn settle_completion(
        &self,
        mut loan: CompletionAccessLoan<'_>,
        candidate: Result<
            crate::preparation::CompletedPhysicalPlanCandidate,
            crate::preparation::FinalPlanCompletionError,
        >,
        bindings: &dyn crate::read_catalog::OriginalCatalog,
    ) -> Result<(), StatementBackendHealthFailure> {
        let taken = loan.seal(bindings).await;
        let outcome = FinalPlanCompletionDriver::pair_completed(candidate, taken);
        {
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            assert!(state.outcome.is_none() && !state.joined);
            state.outcome = Some(outcome);
        }
        // The original outcome and all capabilities are stable before cleanup.
        drop(loan);
        self.close().await
    }
    /// Observe the original verdict without moving its unpaired capabilities.
    pub fn completed_error(&self) -> Option<crate::preparation::FinalPlanCompletionError> {
        let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        match state
            .outcome
            .as_ref()
            .expect("same completed original outcome")
        {
            Ok(_) => None,
            Err(failure) => Some(failure.error().clone()),
        }
    }
    pub fn handoff_completed_in(
        &self,
        destination: &crate::planning_cpu::CoordinatorPlanningCpuSource,
        input: &mut Option<crate::planning_cpu::CompletedReadCpuInput>,
    ) -> Result<(), &'static str> {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if !state.joined || state.health.is_some() {
            return Err("completion Connector exit is unproven");
        }
        destination.install_completed_in(&mut state.outcome, input)
    }
    /// The same Action retains this source across the handoff, including
    /// when the borrower of the final encoding turn is dropped.
    pub async fn encode_write<T: Send + 'static, E: Send + From<String> + 'static>(
        &self,
        dispatcher: crate::cpu::DispatchExecutor,
        work: impl FnOnce() -> Result<T, E> + Send + 'static,
        refusal: fn(novarocks_failure_types::SharedFailureCause) -> E,
    ) -> Result<T, E> {
        let cpu = CoordinatorPlanningCpuSource::new(dispatcher);
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .write_encoding = Some(Arc::clone(&cpu));
        match cpu.evaluate_with(work, refusal).await {
            Ok(result) => result,
            Err(health) => {
                self.retain_health(health.clone());
                Err(format!("{}: {}", health.detail(), health.cause()).into())
            }
        }
    }

    pub async fn close(&self) -> Result<(), StatementBackendHealthFailure> {
        let encoding = self
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .write_encoding
            .clone();
        if let Some(cpu) = encoding {
            if let Err(health) = cpu.close().await {
                self.retain_health(health.clone());
                return Err(health);
            }
            self.state
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .write_encoding = None;
        }
        let (connector, owned_catalog_cpu, system) = {
            let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if state.joined {
                return Ok(());
            }
            (
                state.connector.clone(),
                state.owned_catalog_cpu.clone(),
                state.system.clone(),
            )
        };
        // Keep an already observed CPU cause before driving the other owner.
        // Health selects the original failure; it never skips real cleanup.
        if let Some(health) = owned_catalog_cpu
            .as_ref()
            .and_then(|cpu| cpu.local_health_failure())
        {
            self.retain_health(health);
        }
        if let Some(connector) = &connector {
            let received = self
                .state
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .connector_close_outcome
                .clone();
            let outcome = match received {
                Some(outcome) => outcome,
                None => {
                    let outcome = connector.join_local_closed().await.map_err(|cause| {
                        StatementBackendHealthFailure::actual_exit_unproven(
                            "completion Connector creator actual exit is unproven",
                            cause,
                        )
                    });
                    // Receive this owner's verdict before borrowing the CPU close.
                    // An unhealthy result remains unhealthy after disposition.
                    let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
                    state.connector_close_outcome.get_or_insert(outcome).clone()
                }
            };
            if let Err(health) = outcome {
                self.retain_health(health);
            }
        }
        if let Some(source) = &system
            && let Err(health) = source.close().await
        {
            self.retain_health(health);
        }
        // Only CPU sources created for this custody enter this slot. A Read
        // or EXPLAIN caller's borrowed CPU must remain available for its later
        // candidate/encoding turns and is never closed here.
        if let Some(cpu) = &owned_catalog_cpu
            && let Err(health) = cpu.close().await
        {
            self.retain_health(health);
        }
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(health) = &state.health {
            return Err(health.clone());
        }
        if connector.is_some() || owned_catalog_cpu.is_some() || system.is_some() {
            state.joined = true;
        }
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn install_analysis_for_test(
        &self,
        facts: Arc<Facts>,
        system: Arc<dyn SystemPlanning>,
    ) {
        let mut state = self.state.lock().unwrap();
        assert!(state.facts.is_none() && state.system.is_none() && !state.joined);
        state.facts = Some(facts);
        state.system = Some(system);
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn install_connector_for_test(&self, connector: Arc<CoordinatorConnectorReadFacts>) {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        assert!(state.connector.is_none() && !state.joined);
        state.connector = Some(connector);
    }
}

#[cfg(test)]
mod owned_catalog_cpu_tests {
    use super::*;
    use crate::system_tables::{SystemTableLookup, SystemTableRegistry};
    use novarocks_sql::{
        compiler::{SqlCancellationObservation, SqlCompileControl, SqlSessionContext},
        system_table::SystemTableBinding,
    };
    use std::sync::{
        Condvar,
        atomic::{AtomicBool, Ordering},
    };

    #[derive(Default)]
    struct CatalogGate {
        entered: tokio::sync::Notify,
        armed: AtomicBool,
        released: Mutex<bool>,
        changed: Condvar,
        returned: AtomicBool,
    }
    impl CatalogGate {
        fn release(&self) {
            *self.released.lock().unwrap() = true;
            self.changed.notify_all();
        }
    }
    impl SqlCancellationObservation for CatalogGate {
        fn is_cancelled(&self) -> bool {
            if self.armed.load(Ordering::Acquire) {
                self.entered.notify_one();
                let mut released = self.released.lock().unwrap();
                while !*released {
                    released = self.changed.wait(released).unwrap();
                }
                self.returned.store(true, Ordering::Release);
            }
            false
        }
    }
    struct ReleaseOnDrop(Arc<CatalogGate>);
    impl Drop for ReleaseOnDrop {
        fn drop(&mut self) {
            self.0.release();
        }
    }
    fn query(sql: &str) -> novarocks_sql_parser::ast::Query {
        novarocks_sql_parser::parser::parse_query(sql).unwrap()
    }
    #[tokio::test]
    async fn a_dropped_product_borrow_preserves_the_typed_result_until_source_release() {
        let (mut owners, supervisor) =
            crate::blocking_io::tests::original_executors(tokio::runtime::Handle::current());
        let cpu = CoordinatorPlanningCpuSource::new(owners.dispatcher());
        let gate = Arc::new(CatalogGate::default());
        let _release = ReleaseOnDrop(gate.clone());
        gate.armed.store(true, Ordering::Release);
        let work_gate = gate.clone();
        let output = Arc::new(String::from("original property value"));
        let observed = Arc::downgrade(&output);
        let mut borrowed = Box::pin(cpu.evaluate(move || {
            assert!(!work_gate.is_cancelled());
            Ok(output)
        }));
        assert!(futures::poll!(borrowed.as_mut()).is_pending());
        gate.entered.notified().await;
        drop(borrowed);
        let mut close = Box::pin(cpu.close());
        assert!(futures::poll!(close.as_mut()).is_pending());
        gate.release();
        close.await.expect("original property CPU close");
        assert!(gate.returned.load(Ordering::Acquire));
        assert_eq!(
            observed.upgrade().unwrap().as_str(),
            "original property value"
        );
        drop(cpu);
        drop(supervisor);
        owners.shutdown().await;
        assert!(observed.upgrade().is_none());
    }

    #[tokio::test]
    async fn dropped_catalog_cpu_borrow_remains_owned_until_real_close_without_a_connector() {
        assert_owned_catalog_cpu_close(None).await;
    }
    #[tokio::test]
    async fn retained_health_cannot_skip_the_owned_catalog_cpu_actual_close() {
        let health = StatementBackendHealthFailure::actual_exit_unproven(
            "fixture retains an earlier independent owner failure",
            Arc::new(std::io::Error::other("original fixture health cause")),
        );
        assert_owned_catalog_cpu_close(Some(health)).await;
    }
    async fn assert_owned_catalog_cpu_close(health: Option<StatementBackendHealthFailure>) {
        let (mut owners, supervisor) =
            crate::blocking_io::tests::original_executors(tokio::runtime::Handle::current());
        let (_control, _root, capacity, _capacity_owner) =
            crate::test_support::admitted_internal_fixture();
        let cpu = CoordinatorPlanningCpuSource::new(owners.dispatcher());
        let custody = CoordinatorCompletionCustody::new();
        custody.state.lock().unwrap().owned_catalog_cpu = Some(Arc::clone(&cpu));
        let gate = Arc::new(CatalogGate::default());
        let _release_on_drop = ReleaseOnDrop(Arc::clone(&gate));
        let registry = SystemTableRegistry::try_new([]).unwrap();
        let SystemTableLookup::Declared(declaration) = registry.declare(
            &SystemTableBinding::Catalog("ice".into()),
            "information_schema",
            "schemata",
        ) else {
            panic!("schemata declaration");
        };
        let original_declaration = Arc::downgrade(&declaration);
        cpu.begin_system_snapshot(
            declaration,
            &[0, 1],
            &capacity,
            SqlCompileControl::new(None, gate.clone()),
        )
        .unwrap()
        .unwrap();
        cpu.stage_system_row(
            &[
                Some("ice"),
                Some("actual_schema"),
                Some("utf8"),
                Some("utf8_general_ci"),
                None,
            ]
            .map(crate::system_tables::SystemValueRef::from),
        )
        .unwrap()
        .unwrap();
        gate.armed.store(true, Ordering::Release);
        let mut borrowed = Box::pin(cpu.materialize_system_batch());
        assert!(futures::poll!(borrowed.as_mut()).is_pending());
        gate.entered.notified().await;
        drop(borrowed);
        assert!(
            original_declaration.upgrade().is_some(),
            "original CPU input is still retained"
        );
        assert!(!gate.returned.load(Ordering::Acquire));
        if let Some(health) = &health {
            custody.retain_health(health.clone());
        }
        let mut close = Box::pin(custody.close());
        assert!(
            futures::poll!(close.as_mut()).is_pending(),
            "borrow cancellation cannot substitute for CPU exit"
        );
        {
            let state = custody.state.lock().unwrap();
            assert!(!state.joined);
            assert!(state.connector.is_none());
            assert!(Arc::ptr_eq(state.owned_catalog_cpu.as_ref().unwrap(), &cpu));
        }
        drop(close);
        let mut close = Box::pin(custody.close());
        assert!(futures::poll!(close.as_mut()).is_pending());
        gate.release();
        let outcome = close.await;
        if let Some(health) = &health {
            assert!(
                matches!(outcome, Err(ref failure) if std::ptr::addr_eq(failure.cause(), health.cause()))
            );
            assert!(
                matches!(custody.close().await, Err(ref failure) if std::ptr::addr_eq(failure.cause(), health.cause()))
            );
        } else {
            outcome.expect("actual original catalog CPU close");
        }
        assert!(gate.returned.load(Ordering::Acquire));
        {
            let state = custody.state.lock().unwrap();
            assert_eq!(state.joined, health.is_none());
            assert_eq!(state.health.is_some(), health.is_some());
        }
        let original_field = cpu
            .system_snapshot_field_for_test()
            .expect("original materialized field");
        assert!(original_field.upgrade().is_some());
        assert!(
            custody.resolve_catalog_relations(&[]).await.is_err(),
            "a closed custody cannot rearm its CPU"
        );
        drop(custody);
        assert!(
            original_field.upgrade().is_some(),
            "last original CPU alias owns its output"
        );
        drop(cpu);
        drop(supervisor);
        owners.shutdown().await;
        assert!(
            original_field.upgrade().is_none(),
            "actual Source release retires original output"
        );
        assert!(original_declaration.upgrade().is_none());
    }

    #[tokio::test]
    async fn empty_completion_custody_does_not_close_a_borrowed_planning_cpu() {
        let (mut owners, supervisor) =
            crate::blocking_io::tests::original_executors(tokio::runtime::Handle::current());
        let cpu = CoordinatorPlanningCpuSource::new(owners.dispatcher());
        let custody = CoordinatorCompletionCustody::new();
        custody.close().await.expect("unused custody close");
        assert!(custody.state.lock().unwrap().owned_catalog_cpu.is_none());
        // The actual borrowed Read/Explain CPU can still accept its next turn.
        let logical = cpu
            .logical_catalog_for_input(
                novarocks_sql::compiler::SqlStatementInput::parsed_query(Box::new(query(
                    "SELECT 1 AS retained_value",
                ))),
                SqlSessionContext {
                    current_catalog: None,
                    current_database: "db".into(),
                    optimizer_settings: Default::default(),
                    sql_semantics: Default::default(),
                },
                SqlCompileControl::unbounded(),
            )
            .await
            .expect("same borrowed CPU actual exit")
            .expect("logical query");
        assert!(logical.needs().is_empty());
        drop(logical);
        cpu.close().await.expect("borrower's original CPU close");
        drop(custody);
        drop(cpu);
        drop(supervisor);
        owners.shutdown().await;
    }
}
