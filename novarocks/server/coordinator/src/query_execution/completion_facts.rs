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

mod connector_source;
mod planning_cpu;
pub(crate) mod policies;
mod system_source;
pub(crate) mod table_changes;
pub(crate) mod view_storage;
pub(crate) use planning_cpu::evaluate_change_selectors;
pub(crate) use planning_cpu::{
    CompletedReadCpuInput, CoordinatorPlanningCpuSource, LogicalFinishInput, ReadEncodingInput,
    ReadEncodingPurpose, TableChangesPreparationInput, TableChangesPreparationTarget,
    TableSequenceArgumentsInput,
};
pub(crate) use system_source::{PreparedShowQuery, ShowInput};
#[cfg(test)]
pub(crate) mod test_support;
pub(crate) use connector_source::CoordinatorCompletionCustody;
#[cfg(novarocks_dev_controls)]
pub(crate) use planning_cpu::ReadRewriteInput;

/// Borrow the original Connector and pure CPU sources for one completion.
pub(crate) struct CoordinatorCompletionPorts<'a> {
    pub(crate) connector: &'a CoordinatorCompletionCustody,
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
    CatalogFactPort, ConnectorReadFactPort, MaterializedViewFactPort, QueryCompletionFactSource,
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
use crate::mv::domain::rewrite_prep::freeze_materialized_view_fact_with_ports_async;
use crate::query_execution::connector_read_facts::{
    ConnectorCreatorMode, CoordinatorConnectorReadFacts, FrozenConnectorReadAccess,
};
use crate::query_execution::planning::statistics::resolve_statistics_need_async;
use crate::task_execution::blocking_io::ConnectorBlockingIoSupervisor;
use novarocks_mv::rewrite_index::RewriteIndex;

/// Only the FE's ordinary Apply envelope is known before placement. The actual
/// operation and the peer's receive limit remain transport responsibilities.
pub(crate) fn read_apply_operations_bytes(
    limits: novarocks_rpc_codec::TransportMessageLimits,
) -> Result<usize, &'static str> {
    crate::rpc::transport::apply_operations_max_bytes(
        limits,
        novarocks_coordinator_rpc::wire::apply_method(false),
    )
    .ok_or("Apply request limit cannot hold its response limit field")
}

/// The owners in this process that can answer a compilation question, and the
/// lane their synchronous calls are admitted through.
///
/// One value per process: nothing here is statement-scoped.
#[derive(Clone)]
pub(crate) struct CompletionFactOwners {
    apply_operations_bytes: usize,
    #[cfg(test)]
    pub(crate) catalog_requests: Option<Arc<std::sync::atomic::AtomicUsize>>,
    view_service: Arc<dyn novarocks_query::view::ViewService>,
    system_relations: Arc<novarocks_query::system_tables::SystemTableRegistry>,
    runtime_metadata: Option<Arc<crate::system_tables::CoordinatorRuntimeMetadata>>,
    catalog_service: Arc<QueryCatalogService>,
    catalog_application: Option<Arc<dyn CatalogApplicationPort>>,
    connector_control: Arc<ConnectorControlHost>,
    statistics: Arc<UnifiedStatisticsResolver>,
    materialized_views: RewriteIndex,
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
    ) -> Self {
        self.view_read_functions = Some(view_storage::ViewReadFunctions { catalog, policy });
        self
    }

    pub(crate) fn with_runtime_metadata(
        mut self,
        metadata: Option<Arc<crate::system_tables::CoordinatorRuntimeMetadata>>,
    ) -> Self {
        self.runtime_metadata = metadata;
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
        apply_operations_bytes: usize,
        catalog_service: Arc<QueryCatalogService>,
        catalog_application: Option<Arc<dyn CatalogApplicationPort>>,
        connector_control: Arc<ConnectorControlHost>,
        statistics: Arc<UnifiedStatisticsResolver>,
        materialized_views: RewriteIndex,
        mv_storage_observation: Arc<dyn MvStorageObservationPort>,
        dispatch_executor: novarocks_query::cpu::DispatchExecutor,
        blocking: ConnectorBlockingIoSupervisor,
        view_service: Arc<dyn novarocks_query::view::ViewService>,
        system_relations: Arc<novarocks_query::system_tables::SystemTableRegistry>,
        required_constants: Arc<crate::RequiredConstantInterpreter>,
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
    view_owners: novarocks_query::admitted_query_context::ViewOwners,
    system_table_sources: SystemTableSourcePolicy,
    creator_mode: ConnectorCreatorMode,
    ordinary_query_reads: bool,
    statement_start: Option<novarocks_scalar_types::StatementStartUtc>,
    bindings: Arc<QueryTableBindingStore>,
    connector_context: ConnectorRequestContext,
    current_catalog: Option<Arc<str>>,
    capacity: QueryResultCapacityBinding,
    planning: Option<StatementPlanningInputs>,
    #[cfg(novarocks_dev_controls)]
    rewrite_observation: Option<Arc<ReadRewriteInput>>,
    #[cfg(novarocks_dev_controls)]
    statistics_requests: Option<Arc<std::sync::atomic::AtomicUsize>>,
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

    pub(crate) fn binding_only(
        view_owners: &novarocks_query::admitted_query_context::ViewOwners,
        bindings: Arc<QueryTableBindingStore>,
        connector_context: ConnectorRequestContext,
        current_catalog: Option<&str>,
        work_scope: &novarocks_query::cancellation::deadlines::StatementContext,
        capacity: QueryResultCapacityBinding,
    ) -> Result<Self, novarocks_query::statement_error::StatementError> {
        if !capacity.window_alias().belongs_to(work_scope.results()) {
            return Err(novarocks_query::statement_error::StatementError::Conflict);
        }
        Ok(Self {
            view_owners: view_owners.clone(),
            creator_mode: ConnectorCreatorMode::BindingOnly,
            ordinary_query_reads: false,
            statement_start: None,
            system_table_sources: SystemTableSourcePolicy::Query,
            bindings,
            connector_context,
            current_catalog: current_catalog.map(Arc::from),
            capacity,
            planning: None,
            #[cfg(novarocks_dev_controls)]
            rewrite_observation: None,
            #[cfg(novarocks_dev_controls)]
            statistics_requests: None,
            query_local_overlays: Vec::new(),
        })
    }
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn with_statistics_requests(
        mut self,
        requests: Option<Arc<std::sync::atomic::AtomicUsize>>,
    ) -> Self {
        self.statistics_requests = requests;
        self
    }
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn with_rewrite_observation(
        mut self,
        observer: Option<Arc<ReadRewriteInput>>,
    ) -> Self {
        self.rewrite_observation = observer;
        self
    }
    pub(crate) fn governed_read_io(
        view_owners: &novarocks_query::admitted_query_context::ViewOwners,
        bindings: Arc<QueryTableBindingStore>,
        connector_context: ConnectorRequestContext,
        current_catalog: Option<&str>,
        work_scope: &novarocks_query::cancellation::deadlines::StatementContext,
        capacity: QueryResultCapacityBinding,
    ) -> Result<Self, novarocks_query::statement_error::StatementError> {
        if connector_context
            .io_admission()
            .and_then(|p| p.upgrade())
            .is_none()
        {
            return Err(novarocks_query::statement_error::StatementError::NotReady);
        }
        let mut scope = Self::binding_only(
            view_owners,
            bindings,
            connector_context,
            current_catalog,
            work_scope,
            capacity,
        )?;
        scope.creator_mode = ConnectorCreatorMode::GovernedReadIo;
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
    // does not allocate another binding identity or connector cache.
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

    async fn complete_view_owners(
        &self,
        facts: &mut [CatalogRelationFact],
    ) -> Result<(), SqlCompileError> {
        complete_view_owners(
            facts,
            &self.scope.view_owners,
            self.owners.connector_control.user_groups().as_ref(),
            self.scope.connector_context.stop(),
        )
        .await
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

fn statement_access(
    owners: &CompletionFactOwners,
    scope: &StatementFactScope,
) -> Result<novarocks_access_control::StatementAccess, SqlCompileError> {
    caller_access(
        &scope.connector_context,
        owners.connector_control.access_control(),
    )
}

pub(crate) fn caller_access(
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
    policy: Arc<dyn novarocks_access_control::SystemAccessControl>,
) -> Result<novarocks_access_control::StatementAccess, SqlCompileError> {
    let novarocks_connector_types::OperationIdentity::Statement(subject) = context.identity()
    else {
        return Err(SqlCompileError::InvalidRequest(
            "Statement relation access requires an authenticated caller".into(),
        ));
    };
    Ok(novarocks_access_control::StatementAccess {
        subject: subject.clone(),
        policy,
    })
}

pub(crate) async fn wait_for_access<T>(
    stop: &novarocks_resource_api::stop::StopToken,
    span: novarocks_sql_parser::Span,
    check: impl Future<Output = novarocks_access_control::AccessResult<T>>,
) -> Result<T, SqlCompileError> {
    tokio::select! {
        biased;
        () = stop.stopped() => Err(SqlCompileError::Cancelled),
        result = check => result.map_err(|error| SqlCompileError::access(error, span)),
    }
}

// Design: ADR-0369 (docs/adr/ADR-0369-authorize-view-bodies-in-their-execution-context.md)
/// Resolve identities after collecting the whole batch, including local views.
/// Blank owners are rejected by the analyzer at the original view reference.
pub(crate) async fn complete_view_owners(
    facts: &mut [CatalogRelationFact],
    owners: &novarocks_query::admitted_query_context::ViewOwners,
    groups: &dyn novarocks_access_control::UserGroups,
    stop: &novarocks_resource_api::stop::StopToken,
) -> Result<(), SqlCompileError> {
    use novarocks_connector_types::ViewExecutionMode;
    use novarocks_sql::compiler::CatalogRelationOutcome;
    for fact in facts {
        if let CatalogRelationOutcome::View(view) = fact.outcome()
            && let ViewExecutionMode::Definer { owner } = &view.execution_mode
            && !owner.trim().is_empty()
        {
            let subject = wait_for_access(
                stop,
                novarocks_sql_parser::SYNTHETIC,
                owners.resolve(groups, owner),
            )
            .await?;
            fact.set_view_owner(subject);
        }
    }
    Ok(())
}

pub(crate) async fn check_access_record(
    stop: &novarocks_resource_api::stop::StopToken,
    access: &novarocks_access_control::StatementAccess,
    read: &novarocks_sql::compiler::AccessRecord,
) -> Result<(), SqlCompileError> {
    use novarocks_access_control::{AccessError, CatalogAction, TableName};
    use novarocks_sql::compiler::{AccessTarget, CheckSubject};
    let subject = match &read.context.subject {
        CheckSubject::Statement => &access.subject,
        CheckSubject::Explicit(subject) => subject,
    };
    let delegated = read.context.delegated;
    let (catalog, action) = match &read.target {
        AccessTarget::Relation(target) => {
            let table = TableName::new(&target.relation.namespace, &target.relation.table);
            let branch = target.branch.clone();
            let columns = target.columns.clone();
            (
                &target.relation.catalog,
                if delegated {
                    CatalogAction::CreateViewWithSelectFromColumns {
                        table,
                        branch,
                        columns,
                    }
                } else {
                    CatalogAction::SelectFromColumns {
                        table,
                        branch,
                        columns,
                    }
                },
            )
        }
        AccessTarget::Function {
            catalog,
            schema,
            function,
        } => {
            let schema = schema.clone();
            let function = function.clone();
            (
                catalog,
                if delegated {
                    CatalogAction::CreateViewWithExecuteFunction { schema, function }
                } else {
                    CatalogAction::ExecuteFunction { schema, function }
                },
            )
        }
    };
    wait_for_access(stop, read.span, async {
        access
            .policy
            .check_catalog(subject, catalog, &action)
            .await
            .map_err(|error| match error {
                AccessError::Denied(message) if delegated => AccessError::Denied(format!(
                    "View owner does not have sufficient privileges: {message}"
                )),
                other => other,
            })
    })
    .await
}

#[async_trait]
impl CatalogFactPort for CoordinatorCatalogFacts {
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
                self.scope.connector_context.stop(),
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
        #[cfg(test)]
        if let Some(count) = &self.owners.catalog_requests {
            count.fetch_add(needs.len(), std::sync::atomic::Ordering::SeqCst);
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
                identities: &self.scope.view_owners,
                stop: self.scope.connector_context.stop(),
            }
            .resolve_with_overlays(
                |facts, request| {
                    let control = crate::query_execution::planning::sql_compile_control_from_connector_request(
                        &self.scope.connector_context,
                    );
                    let candidates = facts.catalog_candidates(&request.relation, &control)?;
                    if !candidates.is_empty() {
                        facts.qualifications = self.scope.bindings.observe_catalog_qualifications(
                            &candidates,
                            self.owners.catalog_application.as_deref(),
                        )?;
                    }
                    Ok(())
                },
                needs,
                &self.scope.query_local_overlays,
            )
            .await;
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
        self.complete_view_owners(&mut facts).await?;
        if let novarocks_connector_types::OperationIdentity::Statement(subject) =
            self.scope.connector_context.identity()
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
            #[cfg(novarocks_dev_controls)]
            if let Some(requests) = &self.scope.statistics_requests {
                requests.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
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

#[async_trait]
impl MaterializedViewFactPort for CoordinatorMaterializedViewFacts {
    /// A missing candidate is an optional fact. Original statement control
    /// failures retain their typed outcome.
    async fn resolve_materialized_views(
        &self,
        needs: &[MaterializedViewNeed],
    ) -> Result<Vec<MaterializedViewFact>, SqlCompileError> {
        let mut facts = Vec::with_capacity(needs.len());
        for need in needs {
            let fact = freeze_materialized_view_fact_with_ports_async(
                need,
                &self.owners.materialized_views,
                self.owners.catalog_application.as_deref(),
                &self.scope.bindings,
                self.catalog.as_ref(),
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

/// Install the same concrete Connector and fact ports in the original action's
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
    let connector = Arc::new(
        CoordinatorConnectorReadFacts::binding_only(
            owners.apply_operations_bytes,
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
/// a time. Connector reads are supplied separately because, unlike the other
/// three, answering them takes a capability that belongs to the attempt.
pub(crate) fn statement_fact_source<A>(
    owners: CompletionFactOwners,
    scope: StatementFactScope,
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
        Arc::new(CoordinatorMaterializedViewFacts {
            owners,
            scope,
            catalog,
        }),
        connector_reads,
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

    #[tokio::test]
    async fn owner_source_failure_and_cancellation_are_not_permission_denials() {
        use novarocks_access_control::AccessError;
        use novarocks_access_control_testkit::TestUserGroups;
        use novarocks_query::admitted_query_context::ViewOwners;

        let source = TestUserGroups::default();
        let owner: Arc<str> = "etl".into();
        let owners = ViewOwners::default();
        let stop = novarocks_resource_api::stop::StopSource::new();
        source.groups.lock().unwrap().insert(
            "etl".into(),
            Err(AccessError::SourceUnavailable("groups offline".into())),
        );
        let token = stop.view();
        let check = || {
            wait_for_access(
                &token,
                novarocks_sql_parser::SYNTHETIC,
                owners.resolve(&source, &owner),
            )
        };
        assert!(
            matches!(check().await, Err(SqlCompileError::Compilation(reason)) if reason == "groups offline")
        );
        let (start, entered) = tokio::sync::oneshot::channel();
        *source.pending.lock().unwrap() = Some(start);
        let (result, _) = tokio::join!(check(), async {
            entered.await.unwrap();
            stop.request_stop();
        });
        assert!(matches!(result, Err(SqlCompileError::Cancelled)));
        assert_eq!(*source.calls.lock().unwrap(), ["etl", "etl"]);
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
    fn a_connector_source_is_not_an_absent_relation_or_a_string_failure() {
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
        .expect_err("the original connector refusal is not a catalog fact");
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
