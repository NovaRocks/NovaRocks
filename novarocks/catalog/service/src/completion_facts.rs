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

//! Bind catalog observations to a single statement.
pub mod system_source;
mod table_changes;
use novarocks_query::{
    completion_custody::CoordinatorCompletionCustody,
    planning_cpu::{self, CoordinatorPlanningCpuSource},
};
use std::sync::Arc;

use crate::{CatalogApplicationPort, ConnectorControlHost};
use async_trait::async_trait;
use novarocks_connector_api::connector::{
    ConnectorRequestContext, MvStorageObservationPort, read_stack::ConnectorSession,
};
use novarocks_query::admitted_query_context::QueryResultCapacityBinding;
use novarocks_query::preparation::{
    CatalogFactPort, ConnectorReadFactPort, MaterializedViewFactPort, QueryCompletionFactSource,
    StatisticsFactPort, TableSequenceArgumentFactPort,
};
use novarocks_query::preparation::{CompilationAccess, ConnectorCreatorMode};
use novarocks_sql::compiler::{
    CatalogRelationFact, CatalogRelationNeed, MaterializedViewFact, MaterializedViewNeed,
    SqlCompileError, StatisticsFact, StatisticsNeed, TableSequenceArgumentFact,
    TableSequenceArgumentNeed,
};

use crate::query_catalog::QueryCatalogService;

use novarocks_query::blocking_io::ConnectorBlockingIoSupervisor;
use novarocks_query::connector_read_facts::CoordinatorConnectorReadFacts;

use novarocks_query::preparation::bindings::CatalogResolutionError;
use novarocks_query::preparation::statistics::resolve_statistics_need_async;
use novarocks_query::preparation::unified_statistics::UnifiedStatisticsResolver;

#[derive(Clone)]
pub struct ViewReadFunctions {
    pub catalog: Arc<novarocks_functions::EngineFunctionCatalog>,
    pub policy: novarocks_functions::ConstantValidation,
}

/// View operations use the same selected relations, pins and CPU as the
/// surrounding catalog read. Only the view product interprets lake records.
#[async_trait]
pub trait CatalogViews: Clone + Send + Sync + 'static {
    type Bindings: Default + Send + Sync + 'static;
    type InventoryRow: Send + 'static;

    async fn resolve_relations(
        catalog: &CoordinatorCatalogFacts<Self>,
        needs: &[CatalogRelationNeed],
    ) -> Result<Vec<CatalogRelationFact>, SqlCompileError>;
    async fn resolve_materialized_views(
        catalog: &CoordinatorCatalogFacts<Self>,
        needs: &[MaterializedViewNeed],
    ) -> Result<Vec<MaterializedViewFact>, SqlCompileError>;
    async fn project_rows(
        source: &system_source::CoordinatorSystemTableFacts<Self>,
        request: &novarocks_query::system_tables::SystemTableRequest<'_>,
        batches: &mut novarocks_query::system_tables::Batches<'_>,
    ) -> Result<(), novarocks_query::system_tables::SystemTableError>;
}
type QueryTableBindingStore<V> = novarocks_query::preparation::bindings::BindingScope<
    crate::query_bindings::StatementCatalog,
    <V as CatalogViews>::Bindings,
>;
/// The owners in this process that can answer a compilation question, and the
/// lane their synchronous calls are admitted through.
///
/// The read compiler takes a fresh local catalog snapshot per compilation.
/// It shares the other services, never a previous statement's bindings.
#[derive(Clone)]
pub struct CompletionFactOwners<V: CatalogViews> {
    apply_operations_bytes: usize,
    #[cfg(any(test, feature = "test-support"))]
    pub catalog_requests: Option<Arc<std::sync::atomic::AtomicUsize>>,
    view_service: Arc<dyn novarocks_query::view::ViewService>,
    pub system_relations: Arc<novarocks_query::system_tables::SystemTableRegistry>,
    runtime_metadata: Option<Arc<novarocks_query::system_tables::CoordinatorRuntimeMetadata>>,
    pub catalog_service: Arc<QueryCatalogService>,
    pub catalog_application: Option<Arc<dyn CatalogApplicationPort>>,
    pub connector_control: Arc<ConnectorControlHost>,
    statistics: Arc<UnifiedStatisticsResolver>,
    pub materialized_views: V,
    pub mv_storage_observation: Arc<dyn MvStorageObservationPort>,
    pub view_read_functions: Option<ViewReadFunctions>,
    dispatch_executor: novarocks_query::cpu::DispatchExecutor,
    blocking: ConnectorBlockingIoSupervisor,
    pub required_constants:
        Arc<novarocks_query::preparation::required_constant_eval::RequiredConstantInterpreter>,
}

impl<V: CatalogViews> CompletionFactOwners<V> {
    pub fn with_catalog_snapshot(&self, snapshot: QueryCatalogService) -> Self {
        Self {
            catalog_service: Arc::new(snapshot),
            ..self.clone()
        }
    }
    pub fn dispatch_executor(&self) -> &novarocks_query::cpu::DispatchExecutor {
        &self.dispatch_executor
    }
    pub fn blocking_io(&self) -> &ConnectorBlockingIoSupervisor {
        &self.blocking
    }

    pub fn with_mv_view_functions(
        mut self,
        catalog: Arc<novarocks_functions::EngineFunctionCatalog>,
        policy: novarocks_functions::ConstantValidation,
    ) -> Self {
        self.view_read_functions = Some(ViewReadFunctions { catalog, policy });
        self
    }

    pub fn with_runtime_metadata(
        mut self,
        metadata: Option<Arc<novarocks_query::system_tables::CoordinatorRuntimeMetadata>>,
    ) -> Self {
        self.runtime_metadata = metadata;
        self
    }

    pub fn system_relations(&self) -> &Arc<novarocks_query::system_tables::SystemTableRegistry> {
        &self.system_relations
    }
    #[expect(
        clippy::too_many_arguments,
        reason = "Completion keeps each original fact owner and the required constant interpreter explicit."
    )]
    pub const fn new(
        apply_operations_bytes: usize,
        catalog_service: Arc<QueryCatalogService>,
        catalog_application: Option<Arc<dyn CatalogApplicationPort>>,
        connector_control: Arc<ConnectorControlHost>,
        statistics: Arc<UnifiedStatisticsResolver>,
        materialized_views: V,
        mv_storage_observation: Arc<dyn MvStorageObservationPort>,
        dispatch_executor: novarocks_query::cpu::DispatchExecutor,
        blocking: ConnectorBlockingIoSupervisor,
        view_service: Arc<dyn novarocks_query::view::ViewService>,
        system_relations: Arc<novarocks_query::system_tables::SystemTableRegistry>,
        required_constants: Arc<
            novarocks_query::preparation::required_constant_eval::RequiredConstantInterpreter,
        >,
    ) -> Self {
        Self {
            apply_operations_bytes,
            view_service,
            system_relations,
            runtime_metadata: None,
            catalog_service,
            catalog_application,
            connector_control,
            statistics,
            materialized_views,
            required_constants,
            #[cfg(any(test, feature = "test-support"))]
            catalog_requests: None,
            mv_storage_observation,
            view_read_functions: None,
            dispatch_executor,
            blocking,
        }
    }
}

pub use novarocks_query::preparation::SystemTableSourcePolicy;

/// What one statement adds to those owners.
///
/// The binding store is the statement's own: every fact about a relation is
/// answered against the bindings that statement was admitted under, never
/// against whatever the catalog holds at the moment the question is asked.
#[derive(Clone)]
pub struct StatementFactScope<V: CatalogViews> {
    pub access: CompilationAccess<QueryTableBindingStore<V>>,
    system_table_sources: SystemTableSourcePolicy,
    ordinary_query_reads: bool,
    pub statement_start: Option<novarocks_scalar_types::StatementStartUtc>,
    pub planning: Option<StatementPlanningInputs>,
    #[cfg(novarocks_dev_controls)]
    pub rewrite_observation: Option<Arc<dyn planning_cpu::ReadRewriteInput>>,
    pub query_local_overlays: Vec<crate::query_materializer::QueryLocalTableOverlay>,
}

#[derive(Clone)]
pub struct StatementPlanningInputs {
    cancellation: novarocks_query::cancellation::QueryCancellationView,
    pub batch_target_rows: usize,
    pub control: novarocks_sql::compiler::SqlCompileControl,
    pub cpu: Option<Arc<CoordinatorPlanningCpuSource>>,
}
impl<V: CatalogViews> StatementFactScope<V> {
    pub fn with_ordinary_query_reads(mut self, ordinary_query_reads: bool) -> Self {
        self.ordinary_query_reads = ordinary_query_reads;
        self
    }

    pub fn with_statement_time(
        mut self,
        time: Option<novarocks_scalar_types::StatementTimeEnvironment>,
    ) -> Self {
        self.statement_start = time.map(|environment| environment.start);
        self
    }

    pub fn binding_only(
        view_owners: &novarocks_query::admitted_query_context::ViewOwners,
        bindings: Arc<QueryTableBindingStore<V>>,
        connector_context: ConnectorRequestContext,
        current_catalog: Option<&str>,
        work_scope: &novarocks_query::cancellation::deadlines::StatementContext,
        capacity: QueryResultCapacityBinding,
    ) -> Result<Self, novarocks_query::statement_error::StatementError> {
        CompilationAccess::new(
            ConnectorCreatorMode::BindingOnly,
            view_owners,
            bindings,
            connector_context,
            current_catalog,
            work_scope,
            capacity,
        )
        .map(Self::from_access)
    }
    pub fn from_access(access: CompilationAccess<QueryTableBindingStore<V>>) -> Self {
        Self {
            access,
            ordinary_query_reads: false,
            statement_start: None,
            system_table_sources: SystemTableSourcePolicy::Query,
            planning: None,
            #[cfg(novarocks_dev_controls)]
            rewrite_observation: None,
            query_local_overlays: Vec::new(),
        }
    }
    #[cfg(novarocks_dev_controls)]
    pub fn with_rewrite_observation(
        mut self,
        observer: Option<Arc<dyn planning_cpu::ReadRewriteInput>>,
    ) -> Self {
        self.rewrite_observation = observer;
        self
    }
    pub fn governed_read_io(
        view_owners: &novarocks_query::admitted_query_context::ViewOwners,
        bindings: Arc<QueryTableBindingStore<V>>,
        connector_context: ConnectorRequestContext,
        current_catalog: Option<&str>,
        work_scope: &novarocks_query::cancellation::deadlines::StatementContext,
        capacity: QueryResultCapacityBinding,
    ) -> Result<Self, novarocks_query::statement_error::StatementError> {
        CompilationAccess::new(
            ConnectorCreatorMode::GovernedReadIo,
            view_owners,
            bindings,
            connector_context,
            current_catalog,
            work_scope,
            capacity,
        )
        .map(Self::from_access)
    }
    pub fn with_snapshot_planning_owned(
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
    pub fn with_snapshot_planning(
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
    pub fn with_system_table_source_policy(mut self, policy: SystemTableSourcePolicy) -> Self {
        self.system_table_sources = policy;
        self
    }
    pub fn with_query_local_overlays(
        mut self,
        overlays: Vec<crate::query_materializer::QueryLocalTableOverlay>,
    ) -> Self {
        self.query_local_overlays = overlays;
        self
    }
}

/// Answers relation lookups from the coordinator catalog.
pub struct CoordinatorCatalogFacts<V: CatalogViews> {
    pub local_views:
        Result<novarocks_query::view::LocalViewSnapshot, novarocks_sql::compiler::SqlCompileError>,
    pub owners: CompletionFactOwners<V>,
    pub scope: StatementFactScope<V>,
    // One original fact source serializes its own observation rounds. This
    // does not allocate another binding identity or connector cache.
    pub resolving: tokio::sync::Mutex<()>,
}

impl<V: CatalogViews> CoordinatorCatalogFacts<V> {
    pub fn new(owners: CompletionFactOwners<V>, scope: StatementFactScope<V>) -> Self {
        let local_views = scope
            .access
            .bindings()
            .capture_local_views(|| owners.view_service.catalog_snapshot());
        Self {
            local_views,
            owners,
            scope,
            resolving: tokio::sync::Mutex::const_new(()),
        }
    }

    pub async fn resolve_table_changes(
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

fn statement_access<V: CatalogViews>(
    owners: &CompletionFactOwners<V>,
    scope: &StatementFactScope<V>,
) -> Result<novarocks_access_control::StatementAccess, SqlCompileError> {
    caller_access(
        scope.access.connector_context(),
        owners.connector_control.access_control(),
    )
}

pub use novarocks_query::preparation::access_checks::caller_access;
pub use novarocks_query::preparation::access_checks::{check_access_record, wait_for_access};
#[async_trait]
impl<V: CatalogViews> CatalogFactPort for CoordinatorCatalogFacts<V> {
    async fn check_relation_access(
        &self,
        relations: &[novarocks_sql::compiler::AccessRecord],
    ) -> Result<(), SqlCompileError> {
        if relations.is_empty() {
            return Ok(());
        }
        let access = statement_access(&self.owners, &self.scope)?;
        for read in relations {
            let target = self
                .scope
                .query_local_overlays
                .iter()
                .find_map(|overlay| overlay.mutation_access(read));
            check_access_record(
                self.scope.access.connector_context().stop(),
                &access,
                target.as_ref().unwrap_or(read),
            )
            .await?;
        }
        Ok(())
    }

    async fn resolve_relations(
        &self,
        needs: &[CatalogRelationNeed],
    ) -> Result<Vec<CatalogRelationFact>, novarocks_sql::compiler::SqlCompileError> {
        #[cfg(any(test, feature = "test-support"))]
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

        V::resolve_relations(self, needs).await
    }
}

/// Answers statistics questions from the one unified resolver.
pub struct CoordinatorStatisticsFacts<V: CatalogViews> {
    pub owners: CompletionFactOwners<V>,
    pub scope: StatementFactScope<V>,
}

impl<V: CatalogViews> CoordinatorStatisticsFacts<V> {
    pub const fn new(owners: CompletionFactOwners<V>, scope: StatementFactScope<V>) -> Self {
        Self { owners, scope }
    }
}

#[async_trait]
impl<V: CatalogViews> StatisticsFactPort for CoordinatorStatisticsFacts<V> {
    async fn resolve_statistics(
        &self,
        needs: &[StatisticsNeed],
    ) -> Result<Vec<StatisticsFact>, String> {
        let mut facts = Vec::with_capacity(needs.len());
        for need in needs {
            facts.push(
                resolve_statistics_need_async(
                    self.owners.statistics.as_ref(),
                    self.scope.access.bindings().as_ref(),
                    need,
                    self.scope.access.connector_context(),
                )
                .await?,
            );
        }
        Ok(facts)
    }
}

#[async_trait]
impl<V: CatalogViews> MaterializedViewFactPort for CoordinatorCatalogFacts<V> {
    async fn resolve_materialized_views(
        &self,
        needs: &[MaterializedViewNeed],
    ) -> Result<Vec<MaterializedViewFact>, SqlCompileError> {
        V::resolve_materialized_views(self, needs).await
    }
}

/// Install the same concrete Connector and fact ports in the original action's
/// fixed source before constructing the driver future. Refusal never replaces
/// an older, potentially unfinished source.
pub fn install_coordinator_fact_source<V: CatalogViews>(
    custody: &CoordinatorCompletionCustody,
    owners: CompletionFactOwners<V>,
    scope: StatementFactScope<V>,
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
    let connector = Arc::new(
        CoordinatorConnectorReadFacts::binding_only(
            owners.apply_operations_bytes,
            Arc::clone(&owners.connector_control),
            Arc::clone(scope.access.bindings()),
            session,
            session_properties,
            scope.access.connector_context().clone(),
            owners.blocking.clone(),
            scope.access.capacity().clone(),
        )
        .with_creator_mode(scope.access.creator_mode())
        .with_ordinary_query_reads(scope.ordinary_query_reads),
    );
    let system = system_source::CoordinatorSystemTableFacts::new(owners.clone(), scope.clone())
        .map_err(|error| error.to_string())?;
    let facts = Arc::new(
        statement_fact_source(owners, scope, connector.clone(), system.clone())
            .with_table_changes(table_changes),
    );
    custody
        .install(facts, connector, owned_catalog_cpu, system)
        .map_err(|original| {
            // No work can have been issued by this rejected new port. Destruction
            // is outside the fixed custody lock; the old source remains unchanged.
            drop(original);
            "completion Connector source is already installed".to_owned()
        })
}

struct CoordinatorTableSequenceFacts<V: CatalogViews> {
    interpreter:
        Arc<novarocks_query::preparation::required_constant_eval::RequiredConstantInterpreter>,
    pub scope: StatementFactScope<V>,
}

#[async_trait]
impl<V: CatalogViews> TableSequenceArgumentFactPort for CoordinatorTableSequenceFacts<V> {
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
                self.scope.access.capacity().try_clone().map_err(
                    novarocks_query::preparation::required_constant_eval::work_error_to_compile,
                )?,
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
/// a time. Connector reads are supplied separately because, unlike the other
/// three, answering them takes a capability that belongs to the attempt.
pub fn statement_fact_source<A, V: CatalogViews>(
    owners: CompletionFactOwners<V>,
    scope: StatementFactScope<V>,
    connector_reads: Arc<dyn ConnectorReadFactPort<Access = A>>,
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
        catalog,
        connector_reads,
        system_tables,
    )
    .with_table_sequence(table_sequence)
}
