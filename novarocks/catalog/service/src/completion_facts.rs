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
pub mod table_changes;
use novarocks_query::{
    completion_custody::CoordinatorCompletionCustody, planning_cpu::CoordinatorPlanningCpuSource,
};
use std::sync::Arc;

use crate::{CatalogApplicationPort, ConnectorControlHost};
use async_trait::async_trait;
use novarocks_connector_api::connector::{
    ConnectorRequestContext, MvStorageObservationPort, read_stack::ConnectorSession,
};

use novarocks_query::preparation::{
    CatalogFactPort, ConnectorReadFactPort, MaterializedViewFactPort, QueryCompletionFactSource,
    RelationArgumentFactPort, StatisticsFactPort,
};

use novarocks_sql::compiler::{
    CatalogRelationFact, CatalogRelationNeed, MaterializedViewFact, MaterializedViewNeed,
    RelationArgumentFact, RelationArgumentNeed, SqlCompileError, StatisticsFact, StatisticsNeed,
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
    catalog_requests: novarocks_query::read_catalog::ReadRequests,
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
            catalog_requests: novarocks_query::read_catalog::ReadRequests::new(),
            mv_storage_observation,
            view_read_functions: None,
            dispatch_executor,
            blocking,
        }
    }
}

pub use novarocks_query::preparation::SystemTableSourcePolicy;

use novarocks_query::read_catalog::{StatementFactScope as Scope, StatementPlanningInputs};
pub type StatementFactScope<V> = Scope<QueryTableBindingStore<V>>;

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
}
#[async_trait]
impl<V: CatalogViews> novarocks_query::read_catalog::LogicalCatalog for CoordinatorCatalogFacts<V> {
    async fn resolve_table_changes(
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

pub mod policies;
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
                .find_map(|overlay| overlay.checked_mutation_access(read))
                .transpose()?;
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
        self.owners.catalog_requests.observe(needs.len());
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

        if needs
            .first()
            .is_some_and(|need| need.policy_request().is_some())
        {
            let access = statement_access(&self.owners, &self.scope)?;
            let groups = self.owners.connector_control.user_groups();
            return policies::PolicyReader {
                access: &access,
                groups: groups.as_ref(),
                identities: self.scope.access.view_owners(),
                stop: self.scope.access.connector_context().stop(),
            }
            .resolve_with_overlays(
                |facts, request| {
                    let control = novarocks_query::preparation::planning::sql_compile_control_from_connector_request(
                        self.scope.access.connector_context(),
                    );
                    let candidates = facts.catalog_candidates(&request.relation, &control)?;
                    if !candidates.is_empty() {
                        facts.qualifications = self.scope.access.bindings().observe_catalog_qualifications(
                            &candidates,
                            self.owners.catalog_application.as_deref(),
                        )?;
                    }
                    Ok(())
                }
                ,needs,&self.scope.query_local_overlays).await;
        }
        let evaluated;
        let needs = if needs.iter().any(CatalogRelationNeed::needs_timestamp) {
            let inputs = self.scope.planning.as_ref().ok_or_else(|| {
                SqlCompileError::InvalidRequest(
                    "Temporal pointers require original planning inputs".into(),
                )
            })?;
            let cpu = inputs.cpu.as_ref().ok_or_else(|| {
                SqlCompileError::InvalidRequest(
                    "Temporal pointers require the original planning CPU".into(),
                )
            })?;
            let control = inputs.control.clone();
            let interpreter = Arc::clone(&self.owners.required_constants);
            let capacity = self.scope.access.capacity().try_clone().map_err(
                novarocks_query::preparation::required_constant_eval::work_error_to_compile,
            )?;
            let requests = needs.to_vec();
            evaluated = cpu
                .evaluate_with(
                    move || {
                        use novarocks_query::preparation::required_constant_eval::work_error_to_compile;
                        let window = capacity.try_window_alias().map_err(work_error_to_compile)?;
                        requests
                            .into_iter()
                            .map(|need| {
                                if need.needs_timestamp() {
                                    interpreter.evaluate_timestamp(need, capacity.scope(), &window, &control)
                                } else {
                                    Ok(need)
                                }
                            })
                            .collect::<Result<Vec<_>, _>>()
                    },
                    SqlCompileError::CompilationSource,
                )
                .await
                .map_err(|health| {
                    SqlCompileError::Compilation(format!("Temporal pointer planning failed: {health:?}"))
                })??;
            evaluated.as_slice()
        } else {
            needs
        };
        let mut facts = V::resolve_relations(self, needs).await?;
        if let novarocks_connector_types::OperationIdentity::Statement(subject) =
            self.scope.access.connector_context().identity()
        {
            use novarocks_sql::compiler::CatalogRelationOutcome;
            let access = self.owners.connector_control.access_control();
            for fact in &mut facts {
                if matches!(
                    fact.outcome(),
                    CatalogRelationOutcome::View(_)
                        | CatalogRelationOutcome::Resolved(_)
                        | CatalogRelationOutcome::SystemTable(Ok(_))
                ) && access
                    .may_supply_policies(&fact.relation().catalog)
                    .map_err(|error| {
                        SqlCompileError::access(error, novarocks_sql_parser::SYNTHETIC)
                    })?
                {
                    fact.request_read_policies(subject.clone());
                    break;
                }
            }
        }
        Ok(facts)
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
            #[cfg(novarocks_dev_controls)]
            if let Some(requests) = &self.scope.statistics_requests {
                requests.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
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
        .with_read_purpose(scope.read_purpose),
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

struct CoordinatorRelationArgumentFacts<V: CatalogViews> {
    interpreter:
        Arc<novarocks_query::preparation::required_constant_eval::RequiredConstantInterpreter>,
    pub scope: StatementFactScope<V>,
}

#[async_trait]
impl<V: CatalogViews> RelationArgumentFactPort for CoordinatorRelationArgumentFacts<V> {
    async fn resolve_relation_arguments(
        &self,
        needs: &[RelationArgumentNeed],
    ) -> Result<Vec<RelationArgumentFact>, novarocks_sql::compiler::SqlCompileError> {
        let planning = self
            .scope
            .planning
            .as_ref()
            .and_then(|inputs| inputs.cpu.as_ref())
            .ok_or_else(|| {
                SqlCompileError::InvalidRequest(
                    "Relation arguments require the original planning CPU".into(),
                )
            })?;
        planning
            .relation_arguments(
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
    let relation_arguments = Arc::new(CoordinatorRelationArgumentFacts::<V> {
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
    .with_relation_arguments(relation_arguments)
}

mod original;
