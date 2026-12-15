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

//! How this process answers what the compiler asks.
//!
//! Query application decides what to ask and in what order, and knows nothing
//! about where an answer comes from. These adapters are the other half: each
//! one knows a single owner in this process and nothing about compilation.
//! Neither half can be made to do the other's job, which is the point - it is
//! how the compiler stays pure while its answers come from a catalog, a
//! statistics resolver and a materialized-view inventory that are anything but.
//!
//! Physical observations await their original async owners directly. Schema,
//! revision and selection interpretation then consume those completed facts;
//! the shared connector worker remains only for explicitly authored leaf work.

mod planning_cpu;
mod provider_source;
mod system_source;
mod table_changes;
pub(crate) mod view_storage;
pub(crate) use planning_cpu::{
    CompletedReadCpuInput, CoordinatorPlanningCpuSource, LogicalFinishInput, ReadEncodingInput,
    ReadEncodingPurpose, TableChangesPreparationInput, TableChangesPreparationTarget,
};
pub(crate) use system_source::{PreparedShowQuery, ShowInput};
use view_storage::authorization::MvReadAuthorization;
#[cfg(test)]
pub(crate) mod test_support;
#[cfg(novarocks_dev_controls)]
pub(crate) use planning_cpu::ReadRewriteInput;
pub(crate) use provider_source::CoordinatorCompletionCustody;

/// Borrow the original Provider and pure CPU sources for one completion.
pub(crate) struct CoordinatorCompletionPorts<'a> {
    pub(crate) provider: &'a CoordinatorCompletionCustody,
    pub(crate) cpu: &'a Arc<CoordinatorPlanningCpuSource>,
}

use std::sync::Arc;

use async_trait::async_trait;
use novarocks_catalog::{CatalogApplicationPort, ConnectorControlHost};
#[cfg(novarocks_dev_controls)]
use novarocks_connector_api::connector::ConnectorOperationControl;
use novarocks_connector_api::connector::{
    ConnectorRequestContext, MvStorageObservationPort, read_stack::ConnectorSession,
};
use novarocks_query::admitted_query_context::QueryResultCapacityBinding;
use novarocks_query::preparation::{
    CatalogFactPort, MaterializedViewFactPort, ProviderReadFactPort, QueryCompletionFactSource,
    StatisticsFactPort, TableSequenceArgumentFactPort,
};
use novarocks_sql::compiler::{
    CatalogRelationFact, CatalogRelationNeed, MaterializedViewFact, MaterializedViewNeed,
    SqlCompileError, StatisticsFact, StatisticsNeed, TableSequenceArgumentFact,
    TableSequenceArgumentNeed,
};

use crate::catalog_application::query_bindings::QueryTableBindingStore;
use crate::catalog_application::query_catalog::{
    CatalogResolutionError, CatalogResolutionResult, QueryCatalogService,
};
use crate::catalog_application::query_materializer::{
    CatalogServiceMaterializer, iceberg_table_binding_loader,
};
use crate::connector::UnifiedStatisticsResolver;
use crate::mv::domain::readiness::MvCandidateReader;
use crate::mv::domain::rewrite_prep::{
    freeze_materialized_view_fact_with_ports_async, is_statement_control_failure,
};
use crate::query_execution::planning::statistics::resolve_statistics_need_async;
use crate::query_execution::provider_read_facts::{
    CoordinatorProviderReadFacts, FrozenProviderRead, ProviderCreatorMode,
};
use crate::task_execution::blocking_io::ConnectorBlockingIoSupervisor;

/// The owners in this process that can answer a compilation question, and the
/// lane their synchronous calls are admitted through.
///
/// One value per process: nothing here is statement-scoped.
#[derive(Clone)]
pub(crate) struct CompletionFactOwners {
    #[cfg(test)]
    pub(crate) catalog_requests: Option<Arc<std::sync::atomic::AtomicUsize>>,
    view_service: Arc<dyn novarocks_query::view::ViewService>,
    system_relations: Arc<novarocks_query::system_tables::SystemTableRegistry>,
    runtime_metadata: Option<Arc<crate::system_tables::CoordinatorRuntimeMetadata>>,
    catalog_service: Arc<QueryCatalogService>,
    catalog_application: Option<Arc<dyn CatalogApplicationPort>>,
    connector_control: Arc<ConnectorControlHost>,
    statistics: Arc<UnifiedStatisticsResolver>,
    materialized_views: MvCandidateReader,
    mv_readiness: Arc<crate::mv::domain::readiness::MvReadinessPort>,
    state_store: Option<crate::state_store::execution::StateStoreOriginalBinding>,
    mv_storage_observation: Arc<dyn MvStorageObservationPort>,
    view_read_functions: Option<view_storage::ViewReadFunctions>,
    dispatch_executor: novarocks_query::cpu::DispatchExecutor,
    blocking: ConnectorBlockingIoSupervisor,
    required_constants: Arc<crate::RequiredConstantInterpreter>,
}

impl CompletionFactOwners {
    pub(crate) fn with_mv_view_functions(
        mut self,
        catalog: Arc<novarocks_functions::EngineFunctionCatalog>,
        policy: novarocks_functions::ConstantValidation,
        authorization: Option<Arc<dyn MvReadAuthorization>>,
    ) -> Self {
        self.view_read_functions = Some(view_storage::ViewReadFunctions {
            catalog,
            policy,
            authorization,
        });
        self
    }

    fn materialized_view_management(&self) -> Arc<novarocks_mv::management::ManagementEntrance> {
        Arc::clone(self.mv_readiness.management())
    }

    pub(crate) fn with_runtime_metadata(
        mut self,
        metadata: Option<Arc<crate::system_tables::CoordinatorRuntimeMetadata>>,
    ) -> Self {
        self.runtime_metadata = metadata;
        self
    }

    pub(crate) fn with_state_store_original(
        mut self,
        binding: Option<crate::state_store::execution::StateStoreOriginalBinding>,
    ) -> Self {
        self.state_store = binding;
        self
    }
    pub(crate) fn system_relations(
        &self,
    ) -> &Arc<novarocks_query::system_tables::SystemTableRegistry> {
        &self.system_relations
    }
    #[expect(
        clippy::too_many_arguments,
        reason = "Completion keeps each original fact owner and the required constant interpreter explicit."
    )]
    pub(crate) const fn new(
        catalog_service: Arc<QueryCatalogService>,
        catalog_application: Option<Arc<dyn CatalogApplicationPort>>,
        connector_control: Arc<ConnectorControlHost>,
        statistics: Arc<UnifiedStatisticsResolver>,
        materialized_views: MvCandidateReader,
        mv_storage_observation: Arc<dyn MvStorageObservationPort>,
        dispatch_executor: novarocks_query::cpu::DispatchExecutor,
        blocking: ConnectorBlockingIoSupervisor,
        view_service: Arc<dyn novarocks_query::view::ViewService>,
        system_relations: Arc<novarocks_query::system_tables::SystemTableRegistry>,
        mv_readiness: Arc<crate::mv::domain::readiness::MvReadinessPort>,
        required_constants: Arc<crate::RequiredConstantInterpreter>,
    ) -> Self {
        Self {
            view_service,
            system_relations,
            runtime_metadata: None,
            catalog_service,
            catalog_application,
            connector_control,
            statistics,
            materialized_views,
            mv_readiness,
            state_store: None,
            required_constants,
            #[cfg(test)]
            catalog_requests: None,
            mv_storage_observation,
            view_read_functions: None,
            dispatch_executor,
            blocking,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SystemTableSourcePolicy {
    Query,
    Mutation,
}

/// What one statement adds to those owners.
///
/// The binding store is the statement's own: every fact about a relation is
/// answered against the bindings that statement was admitted under, never
/// against whatever the catalog holds at the moment the question is asked.
#[derive(Clone)]
pub(crate) struct StatementFactScope {
    state_store: StatementStateStore,
    system_table_sources: SystemTableSourcePolicy,
    creator_mode: ProviderCreatorMode,
    ordinary_query_reads: bool,
    statement_start: Option<novarocks_scalar_types::StatementStartUtc>,
    bindings: Arc<QueryTableBindingStore>,
    connector_context: ConnectorRequestContext,
    current_catalog: Option<Arc<str>>,
    query_observer_principal: Option<Arc<str>>,
    capacity: QueryResultCapacityBinding,
    planning: Option<StatementPlanningInputs>,
    #[cfg(novarocks_dev_controls)]
    rewrite_observation: Option<Arc<ReadRewriteInput>>,
    query_local_overlays:
        Vec<crate::catalog_application::query_materializer::QueryLocalTableOverlay>,
}

#[derive(Clone)]
struct StatementPlanningInputs {
    cancellation: novarocks_query::cancellation::QueryCancellationView,
    batch_target_rows: usize,
    control: novarocks_sql::compiler::SqlCompileControl,
    cpu: Option<Arc<CoordinatorPlanningCpuSource>>,
}
#[derive(Clone)]
enum StatementStateStore {
    Legacy,
    Governed(Option<Arc<dyn novarocks_state_store::StateStoreExecutionRequests>>),
}
impl StatementFactScope {
    pub(crate) fn with_ordinary_query_reads(mut self, ordinary_query_reads: bool) -> Self {
        self.ordinary_query_reads = ordinary_query_reads;
        self
    }

    pub(crate) fn with_statement_time(
        mut self,
        time: Option<novarocks_scalar_types::StatementTimeEnvironment>,
    ) -> Self {
        self.statement_start = time.map(|environment| environment.start);
        self
    }

    pub(crate) fn with_query_observer_principal(mut self, principal: Option<Arc<str>>) -> Self {
        self.query_observer_principal = principal;
        self
    }

    pub(crate) fn binding_only(
        bindings: Arc<QueryTableBindingStore>,
        connector_context: ConnectorRequestContext,
        current_catalog: Option<&str>,
        work_scope: &novarocks_workload_control::WorkScope,
        capacity: QueryResultCapacityBinding,
    ) -> Result<Self, novarocks_workload_control::WorkError> {
        if !capacity.window_alias().is_for_scope(work_scope) {
            return Err(novarocks_workload_control::WorkError::Conflict);
        }
        Ok(Self {
            creator_mode: ProviderCreatorMode::BindingOnly,
            ordinary_query_reads: false,
            statement_start: None,
            state_store: StatementStateStore::Legacy,
            system_table_sources: SystemTableSourcePolicy::Query,
            bindings,
            connector_context,
            current_catalog: current_catalog.map(Arc::from),
            query_observer_principal: None,
            capacity,
            planning: None,
            #[cfg(novarocks_dev_controls)]
            rewrite_observation: None,
            query_local_overlays: Vec::new(),
        })
    }
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn with_rewrite_observation(
        mut self,
        observer: Option<Arc<ReadRewriteInput>>,
    ) -> Self {
        self.rewrite_observation = observer;
        self
    }
    /// Retained pre-Original callers select their legacy MV adapter explicitly.
    /// Their Provider I/O is governed, but their StateStore migration is separate.
    pub(crate) fn governed_read_io(
        bindings: Arc<QueryTableBindingStore>,
        connector_context: ConnectorRequestContext,
        current_catalog: Option<&str>,
        work_scope: &novarocks_workload_control::WorkScope,
        capacity: QueryResultCapacityBinding,
    ) -> Result<Self, novarocks_workload_control::WorkError> {
        let mut scope = Self::governed_read_io_in(
            bindings,
            connector_context,
            current_catalog,
            work_scope,
            capacity,
            None,
        )?;
        scope.state_store = StatementStateStore::Legacy;
        Ok(scope)
    }
    /// Migrated Read explicitly supplies its request view. Missing Original
    /// execution makes optional MV rewrite unavailable, never a legacy fallback.
    pub(crate) fn governed_read_io_in(
        bindings: Arc<QueryTableBindingStore>,
        connector_context: ConnectorRequestContext,
        current_catalog: Option<&str>,
        work_scope: &novarocks_workload_control::WorkScope,
        capacity: QueryResultCapacityBinding,
        state_store: Option<Arc<dyn novarocks_state_store::StateStoreExecutionRequests>>,
    ) -> Result<Self, novarocks_workload_control::WorkError> {
        if connector_context
            .io_admission()
            .and_then(|p| p.upgrade())
            .is_none()
        {
            return Err(novarocks_workload_control::WorkError::NotReady);
        }
        let mut scope = Self::binding_only(
            bindings,
            connector_context,
            current_catalog,
            work_scope,
            capacity,
        )?;
        scope.creator_mode = ProviderCreatorMode::GovernedReadIo;
        scope.state_store = StatementStateStore::Governed(state_store);
        Ok(scope)
    }
    pub(crate) fn with_snapshot_planning_owned(
        mut self,
        control: novarocks_sql::compiler::SqlCompileControl,
        cancellation: novarocks_query::cancellation::QueryCancellationView,
    ) -> Self {
        self.planning = Some(StatementPlanningInputs {
            cancellation,
            batch_target_rows: novarocks_connector_api::connector::ENGINE_OUTPUT_POLICY
                .max_rows
                .get() as usize,
            control,
            cpu: None,
        });
        self
    }
    pub(crate) fn with_snapshot_planning(
        mut self,
        control: novarocks_sql::compiler::SqlCompileControl,
        cancellation: novarocks_query::cancellation::QueryCancellationView,
        cpu: Arc<CoordinatorPlanningCpuSource>,
    ) -> Self {
        self.planning = Some(StatementPlanningInputs {
            cancellation,
            batch_target_rows: novarocks_connector_api::connector::ENGINE_OUTPUT_POLICY
                .max_rows
                .get() as usize,
            control,
            cpu: Some(cpu),
        });
        self
    }
    pub(crate) fn with_system_table_source_policy(
        mut self,
        policy: SystemTableSourcePolicy,
    ) -> Self {
        self.system_table_sources = policy;
        self
    }
    pub(crate) fn with_query_local_overlays(
        mut self,
        overlays: Vec<crate::catalog_application::query_materializer::QueryLocalTableOverlay>,
    ) -> Self {
        self.query_local_overlays = overlays;
        self
    }
}

/// Answers relation lookups from the coordinator catalog.
pub(crate) struct CoordinatorCatalogFacts {
    local_views:
        Result<novarocks_query::view::LocalViewSnapshot, novarocks_sql::compiler::SqlCompileError>,
    owners: CompletionFactOwners,
    scope: StatementFactScope,
    // One original fact source serializes its own observation rounds. This
    // does not allocate another binding identity or provider cache.
    resolving: tokio::sync::Mutex<()>,
}

impl CoordinatorCatalogFacts {
    pub(crate) fn new(owners: CompletionFactOwners, scope: StatementFactScope) -> Self {
        let local_views = scope
            .bindings
            .capture_local_views(|| owners.view_service.catalog_snapshot());
        Self {
            local_views,
            owners,
            scope,
            resolving: tokio::sync::Mutex::const_new(()),
        }
    }

    fn materializer(
        &self,
    ) -> Result<
        crate::catalog_application::query_materializer::CatalogServiceMaterializer<'_>,
        SqlCompileError,
    > {
        let loader = iceberg_table_binding_loader(
            self.owners.connector_control.as_ref(),
            self.scope.connector_context.clone(),
        );
        Ok(CatalogServiceMaterializer::new_with_query_local_overlays(
            self.scope.current_catalog.as_deref(),
            self.owners.catalog_service.as_ref(),
            Arc::clone(&self.scope.bindings),
            loader,
            self.scope.query_local_overlays.clone(),
        )
        .with_catalog_application(self.owners.catalog_application.as_deref())
        .with_local_views(self.local_views.clone()?)
        .with_system_relations(self.owners.system_relations().clone()))
    }

    pub(crate) async fn resolve_table_changes(
        &self,
        session: ConnectorSession,
        needs: &[novarocks_sql::compiler::TableChangesNeed],
    ) -> Result<Vec<novarocks_sql::compiler::TableChangesFact>, SqlCompileError> {
        use novarocks_query::preparation::TableChangesFactPort;
        table_changes::CoordinatorTableChangesFacts {
            owners: self.owners.clone(),
            scope: self.scope.clone(),
            session,
        }
        .resolve_table_changes(needs)
        .await
    }
}

#[async_trait]
impl CatalogFactPort for CoordinatorCatalogFacts {
    async fn resolve_relations(
        &self,
        needs: &[CatalogRelationNeed],
    ) -> Result<Vec<CatalogRelationFact>, novarocks_sql::compiler::SqlCompileError> {
        #[cfg(test)]
        if let Some(count) = &self.owners.catalog_requests {
            count.fetch_add(needs.len(), std::sync::atomic::Ordering::SeqCst);
        }
        let _round = self.resolving.lock().await;
        if self.scope.system_table_sources == SystemTableSourcePolicy::Mutation
            && needs.iter().any(|need| {
                need.target() == novarocks_sql::compiler::CatalogLookupTarget::SystemTable
            })
        {
            return Err(novarocks_sql::compiler::SqlCompileError::CompilationSource(
                novarocks_failure_types::SharedFailureCause::new(
                    novarocks_connector_types::ConnectorError::new(
                        novarocks_connector_types::ConnectorErrorKind::Unsupported,
                        "system tables are unsupported in DELETE, UPDATE and MERGE sources",
                    ),
                ),
            ));
        }

        let materializer = self.materializer()?;
        let mut visiting = std::collections::HashSet::new();
        let historical_names: std::collections::HashSet<_> = needs
            .iter()
            .filter(|need| need.version().is_some())
            .map(CatalogRelationNeed::relation)
            .collect();
        let mut facts = Vec::with_capacity(needs.len());
        for need in needs {
            // Local views and generated overlays retain their precedence.
            if let Some(fact) = materializer.local_view_fact(need) {
                facts.push(fact?);
                continue;
            }
            facts.push(
                self.resolve_view_storage(
                    &materializer,
                    need,
                    historical_names.contains(need.relation()),
                    need.allows_fresh_mv_storage(),
                    &mut visiting,
                )
                .await?,
            );
        }
        Ok(facts)
    }
}

/// One relation, resolved and turned back into the answer to its own question.
///
/// Absence and failure are different answers, and only absence is the
/// compiler's to interpret: a relation that is not there is a fact about the
/// query, while a catalog that could not say is a fact about this process. The
/// second must not be flattened into the first, or a query over a healthy table
/// would report that the table does not exist whenever the catalog is down.
pub(crate) fn catalog_fact_from(
    need: &CatalogRelationNeed,
    resolved: CatalogResolutionResult<novarocks_sql::planning::catalog::ResolvedAnalyzerTable>,
) -> Result<CatalogRelationFact, novarocks_sql::compiler::SqlCompileError> {
    match resolved {
        Ok(table) => CatalogRelationFact::resolved(need, table),
        Err(CatalogResolutionError::Missing { kind, reason }) => {
            CatalogRelationFact::missing_with_kind(need, kind, reason)
        }
        Err(error @ CatalogResolutionError::Failed { .. }) => {
            return Err(error.into_compile());
        }
    }
    .map_err(|error| {
        novarocks_sql::compiler::SqlCompileError::Compilation(format!(
            "build catalog completion fact: {error}"
        ))
    })
}

/// Answers statistics questions from the one unified resolver.
pub(crate) struct CoordinatorStatisticsFacts {
    owners: CompletionFactOwners,
    scope: StatementFactScope,
}

impl CoordinatorStatisticsFacts {
    pub(crate) const fn new(owners: CompletionFactOwners, scope: StatementFactScope) -> Self {
        Self { owners, scope }
    }
}

#[async_trait]
impl StatisticsFactPort for CoordinatorStatisticsFacts {
    async fn resolve_statistics(
        &self,
        needs: &[StatisticsNeed],
    ) -> Result<Vec<StatisticsFact>, String> {
        let mut facts = Vec::with_capacity(needs.len());
        for need in needs {
            facts.push(
                resolve_statistics_need_async(
                    self.owners.statistics.as_ref(),
                    self.scope.bindings.as_ref(),
                    need,
                    &self.scope.connector_context,
                )
                .await?,
            );
        }
        Ok(facts)
    }
}

/// Answers materialized-view discovery from the request-local inventory.
pub(crate) struct CoordinatorMaterializedViewFacts {
    owners: CompletionFactOwners,
    scope: StatementFactScope,
    catalog: Arc<CoordinatorCatalogFacts>,
}

impl CoordinatorMaterializedViewFacts {
    #[cfg(test)]
    pub(crate) fn new(owners: CompletionFactOwners, scope: StatementFactScope) -> Self {
        let catalog = Arc::new(CoordinatorCatalogFacts::new(owners.clone(), scope.clone()));
        Self {
            owners,
            scope,
            catalog,
        }
    }
}

#[async_trait]
impl MaterializedViewFactPort for CoordinatorMaterializedViewFacts {
    /// A missing candidate is an optional fact. Original statement control
    /// failures retain their typed outcome.
    async fn resolve_materialized_views(
        &self,
        needs: &[MaterializedViewNeed],
    ) -> Result<Vec<MaterializedViewFact>, SqlCompileError> {
        let candidate = match &self.scope.state_store {
            StatementStateStore::Legacy => self.owners.materialized_views.clone(),
            StatementStateStore::Governed(Some(requests)) => self
                .owners
                .materialized_views
                .in_requests(Arc::clone(requests)),
            StatementStateStore::Governed(None) => {
                return Ok(needs
                    .iter()
                    .map(|need| {
                        MaterializedViewFact::missing(
                            need,
                            "materialized-view original execution is unavailable",
                        )
                        .expect("a static MV capability diagnostic is non-empty")
                    })
                    .collect());
            }
        };
        let mut facts = Vec::with_capacity(needs.len());
        for need in needs {
            // MV discovery may be the first completion question. Resolve the
            // original relation needs on the catalog fact owner's same memo.
            // Optional discovery cannot change the error outcome of base SQL.
            if let Err(error) = self.catalog.resolve_relations(need.relation_needs()).await {
                if is_statement_control_failure(&error) {
                    return Err(error);
                }
                tracing::debug!(%error, "skip MV rewrite without original catalog observations");
                facts.push(MaterializedViewFact::observed(need, Vec::new()));
                continue;
            }
            let fact = freeze_materialized_view_fact_with_ports_async(
                need,
                &candidate,
                self.owners.connector_control.as_ref(),
                &self.scope.bindings,
                Some(self.catalog.as_ref()),
                &self.scope.connector_context,
            )
            .await?;
            #[cfg(novarocks_dev_controls)]
            if let Some(rewrite) = &self.scope.rewrite_observation
                && matches!(
                    fact.outcome(),
                    novarocks_sql::compiler::MaterializedViewOutcome::Observed(definitions)
                    if !definitions.is_empty()
                )
                && let Err(error) = rewrite
                    .controls
                    .after_verified_rewrite_candidate(
                        rewrite.catalog.as_deref(),
                        &rewrite.database,
                        &rewrite.query,
                        rewrite.target.as_ref(),
                        &rewrite.cancellation,
                    )
                    .await
            {
                self.scope
                    .connector_context
                    .original_operation_control()
                    .check_active()
                    .map_err(|cause| {
                        CatalogResolutionError::from_connector(cause).into_compile()
                    })?;
                return Err(SqlCompileError::InvalidRequest(error));
            }
            facts.push(fact);
        }
        Ok(facts)
    }
}

/// Install the same concrete Provider and fact ports in the original action's
/// fixed source before constructing the driver future. Refusal never replaces
/// an older, potentially unfinished source.
pub(crate) fn install_coordinator_fact_source(
    custody: &CoordinatorCompletionCustody,
    owners: CompletionFactOwners,
    scope: StatementFactScope,
    session: ConnectorSession,
    session_properties: Arc<novarocks_query::sql::session::registry::SessionPropertyInputs>,
) -> Result<(), String> {
    let mut scope = scope;
    let owned_catalog_cpu = scope.planning.as_mut().and_then(|input| {
        if input.cpu.is_some() {
            return None;
        }
        let cpu = CoordinatorPlanningCpuSource::new(owners.dispatch_executor.clone());
        input.cpu = Some(Arc::clone(&cpu));
        Some(cpu)
    });
    let table_changes = Arc::new(table_changes::CoordinatorTableChangesFacts {
        owners: owners.clone(),
        scope: scope.clone(),
        session: session.clone(),
    });
    let provider = Arc::new(
        CoordinatorProviderReadFacts::binding_only(
            Arc::clone(&owners.connector_control),
            Arc::clone(&scope.bindings),
            session,
            session_properties,
            scope.connector_context.clone(),
            owners.blocking.clone(),
            scope.capacity.clone(),
        )
        .with_creator_mode(scope.creator_mode)
        .with_ordinary_query_reads(scope.ordinary_query_reads),
    );
    let system = system_source::CoordinatorSystemTableFacts::new(owners.clone(), scope.clone())
        .map_err(|error| error.to_string())?;
    let facts = Arc::new(
        statement_fact_source(owners, scope, provider.clone(), system.clone())
            .with_table_changes(table_changes),
    );
    custody
        .install(facts, provider, owned_catalog_cpu, system)
        .map_err(|original| {
            // No work can have been issued by this rejected new port. Destruction
            // is outside the fixed custody lock; the old source remains unchanged.
            drop(original);
            "completion Provider source is already installed".to_owned()
        })
}

struct CoordinatorTableSequenceFacts {
    interpreter: Arc<crate::RequiredConstantInterpreter>,
    scope: StatementFactScope,
}

#[async_trait]
impl TableSequenceArgumentFactPort for CoordinatorTableSequenceFacts {
    async fn resolve_table_sequence(
        &self,
        needs: &[TableSequenceArgumentNeed],
    ) -> Result<Vec<TableSequenceArgumentFact>, novarocks_sql::compiler::SqlCompileError> {
        let planning = self
            .scope
            .planning
            .as_ref()
            .and_then(|inputs| inputs.cpu.as_ref())
            .ok_or_else(|| {
                SqlCompileError::InvalidRequest(
                    "Table sequence arguments require the original planning CPU".into(),
                )
            })?;
        planning
            .table_sequence_arguments(
                Arc::clone(&self.interpreter),
                self.scope
                    .capacity
                    .try_clone()
                    .map_err(super::required_constant_eval::work_error_to_compile)?,
                needs.to_vec(),
            )
            .await
            .map_err(|health| {
                SqlCompileError::Compilation(format!("Table argument CPU failed: {health:?}"))
            })?
    }
}

/// The one fact source one statement's completion is driven with.
///
/// Assembling it in a single place is what makes "each kind of question reaches
/// exactly one owner" true of a whole statement rather than of one call site at
/// a time. Provider reads are supplied separately because, unlike the other
/// three, answering them takes a capability that belongs to the attempt.
pub(crate) fn statement_fact_source<A>(
    owners: CompletionFactOwners,
    scope: StatementFactScope,
    provider_reads: Arc<dyn ProviderReadFactPort<Access = A>>,
    system_tables: Arc<dyn novarocks_query::preparation::SystemTableSnapshotFactPort>,
) -> QueryCompletionFactSource<A> {
    let table_sequence = Arc::new(CoordinatorTableSequenceFacts {
        interpreter: Arc::clone(&owners.required_constants),
        scope: scope.clone(),
    });
    let catalog = Arc::new(CoordinatorCatalogFacts::new(owners.clone(), scope.clone()));
    QueryCompletionFactSource::new(
        catalog.clone(),
        Arc::new(CoordinatorStatisticsFacts::new(
            owners.clone(),
            scope.clone(),
        )),
        Arc::new(CoordinatorMaterializedViewFacts {
            owners,
            scope,
            catalog,
        }),
        provider_reads,
        system_tables,
    )
    .with_table_sequence(table_sequence)
}

#[cfg(test)]
mod tests {
    use novarocks_catalog_types::naming::TableIdentity;
    use novarocks_sql::compiler::{CatalogLookupTarget, CatalogRelationOutcome, fixtures};
    use novarocks_sql::planning::catalog::TableLookupMode;

    use super::*;

    fn a_need() -> CatalogRelationNeed {
        fixtures::catalog_relation_need(
            1,
            TableIdentity::new("iceberg", "db", "orders"),
            CatalogLookupTarget::Table {
                mode: TableLookupMode::SchemaOnly,
            },
        )
        .expect("catalog relation need")
    }

    /// A relation that is not there is a fact about the query. The compiler
    /// can act on it - a missing table is an error it raises itself, with the
    /// name it asked about.
    #[test]
    fn an_absent_relation_becomes_a_fact() {
        let need = a_need();
        let fact = catalog_fact_from(&need, Err(CatalogResolutionError::missing("no such table")))
            .expect("absence is an answer");
        assert!(matches!(
            fact.outcome(),
            CatalogRelationOutcome::Missing { .. }
        ));
        assert_eq!(fact.relation(), need.relation());
    }

    /// A catalog that could not say is a fact about this process, and it must
    /// not become the other one. Flattened into absence, a query over a
    /// healthy table would report that the table does not exist for as long as
    /// its catalog was unreachable.
    #[test]
    fn a_catalog_that_could_not_answer_fails_the_query() {
        let error = catalog_fact_from(
            &a_need(),
            Err(CatalogResolutionError::failed("REST timeout")),
        )
        .expect_err("a catalog that could not say has answered nothing");
        assert!(error.to_string().contains("REST timeout"), "{error}");
    }

    #[test]
    fn a_provider_source_is_not_an_absent_relation_or_a_string_failure() {
        use novarocks_scalar_types::{
            CompileControlError, owned_resources::layout::LayoutResourceError,
        };
        let original = CompileControlError::from_domain(LayoutResourceError::SourceModel);
        let error = catalog_fact_from(
            &a_need(),
            Err(CatalogResolutionError::from_connector(
                novarocks_connector_types::ConnectorError::compile_interruption(original.clone()),
            )),
        )
        .expect_err("the original provider refusal is not a catalog fact");
        assert_eq!(
            error,
            novarocks_sql::compiler::SqlCompileError::from(original)
        );
        let novarocks_sql::compiler::SqlCompileError::CompilationSource(source) = error else {
            panic!("original domain source");
        };
        assert_eq!(
            source.downcast_ref::<LayoutResourceError>(),
            Some(&LayoutResourceError::SourceModel)
        );
    }
}

#[cfg(test)]
mod held_port_tests;
