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

//! Per-compilation catalog bindings shared across all planning rounds.
use crate::sql::session::registry::SessionPropertyInputs;
use crate::{
    admitted_query_context::QueryResultCapacityBinding,
    completion_custody::CoordinatorCompletionCustody,
    planning_cpu::CoordinatorPlanningCpuSource,
    preparation::{
        CatalogFactPort, CompilationAccess, ConnectorCreatorMode, SystemTableSourcePolicy,
        bindings::{QueryTableBinding, QueryTableBindingKey},
    },
};
use novarocks_connector_api::connector::{
    ConnectorRequestContext,
    read_stack::{ConnectorReadRelationPurpose, ConnectorSession},
};
use novarocks_sql::{
    binding::SqlTableBindingId,
    compiler::{CatalogQualifications, SqlCompileError, TableChangesFact, TableChangesNeed},
};
use std::sync::Arc;

pub type OverlayKey = (
    String,
    String,
    String,
    novarocks_sql::compiler::CheckSubject,
);

/// One application-owned relation overlay for a generated query.
///
/// The overlay is a binding factory, not a planner table definition: generated rewrite and MV
/// reads must supply their frozen connector facts to the request-local store
/// before SQL sees the resulting tokenized table.  Keeping the factory here
/// prevents a synthetic relation from leaking into the shared catalog.
#[derive(Clone)]
pub struct QueryLocalTableOverlay {
    pub catalog: String,
    namespace: String,
    table: String,
    target_policies: Option<novarocks_sql::compiler::RelationPolicyFacts>,
    mutation_target: Option<(String, Option<String>)>,
    pub reader: novarocks_sql::compiler::CheckSubject,
    mutation_locators: Vec<String>,
    pub key: QueryTableBindingKey,
    pub materialize:
        Arc<dyn Fn(SqlTableBindingId) -> Result<QueryTableBinding, String> + Send + Sync + 'static>,
}

impl QueryLocalTableOverlay {
    /// Every generated relation retains its canonical catalog identity.
    /// Identical namespace and table names in different catalogs do not alias.
    pub fn for_catalog(
        catalog: impl Into<String>,
        namespace: impl Into<String>,
        table: impl Into<String>,
        key: QueryTableBindingKey,
        materialize: impl Fn(SqlTableBindingId) -> Result<QueryTableBinding, String>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self {
            catalog: catalog.into(),
            namespace: namespace.into(),
            table: table.into(),
            target_policies: None,
            mutation_target: None,
            reader: novarocks_sql::compiler::CheckSubject::Statement,
            mutation_locators: Vec::new(),
            key,
            materialize: Arc::new(materialize),
        }
    }

    pub fn with_reader(mut self, reader: novarocks_sql::compiler::CheckSubject) -> Self {
        self.reader = reader;
        self
    }

    /// The signed match lookup may isolate the target under a generated name
    /// and replace the branch selector with a snapshot. Retain its SQL identity.
    pub fn with_target_policies(
        mut self,
        policies: novarocks_sql::compiler::RelationPolicyFacts,
    ) -> Self {
        self.target_policies = Some(policies);
        self
    }
    pub fn mutation_policies(
        &self,
        request: &novarocks_sql::compiler::RelationPolicyRequest,
    ) -> Option<novarocks_sql::compiler::RelationPolicyFacts> {
        if !request.is_generated_target()
            || request.relation.catalog != self.catalog
            || request.relation.namespace != self.namespace
            || request.relation.table != self.table
        {
            return None;
        }
        self.target_policies
            .clone()
            .or_else(|| self.mutation_target.as_ref().map(|_| Default::default()))
    }
    pub fn with_mutation_target(mut self, table: &str, branch: Option<String>) -> Self {
        self.mutation_target = Some((table.to_owned(), branch));
        self
    }

    pub fn with_mutation_locators(mut self, names: Vec<String>) -> Self {
        self.mutation_locators = names;
        self
    }

    /// Access records contain only user references on the generated target.
    /// An original column with a similar name remains visible.
    pub fn checked_mutation_access(
        &self,
        read: &novarocks_sql::compiler::AccessRecord,
    ) -> Option<
        Result<novarocks_sql::compiler::AccessRecord, novarocks_sql::compiler::SqlCompileError>,
    > {
        let original = self.mutation_access(read)?;
        let fields = original.relation()?;
        if let Some(name) = self
            .mutation_locators
            .iter()
            .find(|name| fields.columns.contains(*name))
        {
            return Some(Err(novarocks_sql::compiler::SqlCompileError::Analyze(
                novarocks_sql::analyze_error::AnalyzeError::unknown_column(
                    format!("Column '{name}' cannot be resolved"),
                    read.span,
                ),
            )));
        }
        Some(Ok(original))
    }

    pub fn mutation_access(
        &self,
        read: &novarocks_sql::compiler::AccessRecord,
    ) -> Option<novarocks_sql::compiler::AccessRecord> {
        let (target, branch) = self.mutation_target.as_ref()?;
        let fields = read.relation()?;
        if read.span != novarocks_sql_parser::SYNTHETIC
            || fields.relation.catalog != self.catalog
            || fields.relation.namespace != self.namespace
            || fields.relation.table != self.table
        {
            return None;
        }
        let mut original = fields.clone();
        original.relation.table.clone_from(target);
        original.branch.clone_from(branch);
        Some(novarocks_sql::compiler::AccessRecord {
            target: novarocks_sql::compiler::AccessTarget::Relation(original),
            context: read.context.clone(),
            span: read.span,
        })
    }

    pub fn lookup_key(&self) -> OverlayKey {
        (
            self.catalog.to_lowercase(),
            self.namespace.to_ascii_lowercase(),
            self.table.to_ascii_lowercase(),
            self.reader.clone(),
        )
    }
}

/// What one statement adds to those owners.
///
/// The binding store is the statement's own: every fact about a relation is
/// answered against the bindings that statement was admitted under, never
/// against whatever the catalog holds at the moment the question is asked.
pub struct StatementFactScope<B: ?Sized> {
    pub access: CompilationAccess<B>,
    pub system_table_sources: SystemTableSourcePolicy,
    pub read_purpose: ConnectorReadRelationPurpose,
    pub statement_start: Option<novarocks_scalar_types::StatementStartUtc>,
    pub planning: Option<StatementPlanningInputs>,
    #[cfg(novarocks_dev_controls)]
    pub statistics_requests: Option<Arc<std::sync::atomic::AtomicUsize>>,
    #[cfg(novarocks_dev_controls)]
    pub rewrite_observation: Option<Arc<dyn crate::planning_cpu::ReadRewriteInput>>,
    pub query_local_overlays: Vec<QueryLocalTableOverlay>,
}

#[derive(Clone)]
pub struct StatementPlanningInputs {
    pub cancellation: crate::cancellation::QueryCancellationView,
    pub batch_target_rows: usize,
    pub control: novarocks_sql::compiler::SqlCompileControl,
    pub cpu: Option<Arc<CoordinatorPlanningCpuSource>>,
}
impl<B: ?Sized> StatementFactScope<B> {
    pub fn with_query_scan(self, parameterized: bool) -> Self {
        self.with_read_purpose(if parameterized {
            ConnectorReadRelationPurpose::OrdinaryFullTableScan
        } else {
            ConnectorReadRelationPurpose::OrdinaryBaseTableScan
        })
    }

    pub fn with_read_purpose(mut self, read_purpose: ConnectorReadRelationPurpose) -> Self {
        self.read_purpose = read_purpose;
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
        view_owners: &crate::admitted_query_context::ViewOwners,
        bindings: Arc<B>,
        connector_context: ConnectorRequestContext,
        current_catalog: Option<&str>,
        work_scope: &crate::cancellation::deadlines::StatementContext,
        capacity: QueryResultCapacityBinding,
    ) -> Result<Self, crate::statement_error::StatementError> {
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
    pub fn from_access(access: CompilationAccess<B>) -> Self {
        Self {
            access,
            read_purpose: ConnectorReadRelationPurpose::FullObservation,
            statement_start: None,
            system_table_sources: SystemTableSourcePolicy::Query,
            planning: None,
            #[cfg(novarocks_dev_controls)]
            statistics_requests: None,
            #[cfg(novarocks_dev_controls)]
            rewrite_observation: None,
            query_local_overlays: Vec::new(),
        }
    }
    #[cfg(novarocks_dev_controls)]
    pub fn with_statistics_requests(
        mut self,
        n: Option<Arc<std::sync::atomic::AtomicUsize>>,
    ) -> Self {
        self.statistics_requests = n;
        self
    }
    #[cfg(novarocks_dev_controls)]
    pub fn with_rewrite_observation(
        mut self,
        observer: Option<Arc<dyn crate::planning_cpu::ReadRewriteInput>>,
    ) -> Self {
        self.rewrite_observation = observer;
        self
    }
    pub fn governed_read_io(
        view_owners: &crate::admitted_query_context::ViewOwners,
        bindings: Arc<B>,
        connector_context: ConnectorRequestContext,
        current_catalog: Option<&str>,
        work_scope: &crate::cancellation::deadlines::StatementContext,
        capacity: QueryResultCapacityBinding,
    ) -> Result<Self, crate::statement_error::StatementError> {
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
        cancellation: crate::cancellation::QueryCancellationView,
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
        cancellation: crate::cancellation::QueryCancellationView,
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
    pub fn with_query_local_overlays(mut self, overlays: Vec<QueryLocalTableOverlay>) -> Self {
        self.query_local_overlays = overlays;
        self
    }
}

impl<B: ?Sized> Clone for StatementFactScope<B> {
    fn clone(&self) -> Self {
        Self {
            access: self.access.clone(),
            system_table_sources: self.system_table_sources,
            read_purpose: self.read_purpose,
            statement_start: self.statement_start,
            planning: self.planning.clone(),
            #[cfg(novarocks_dev_controls)]
            statistics_requests: self.statistics_requests.clone(),
            #[cfg(novarocks_dev_controls)]
            rewrite_observation: self.rewrite_observation.clone(),
            query_local_overlays: self.query_local_overlays.clone(),
        }
    }
}

use crate::{
    blocking_io::ConnectorBlockingIoSupervisor, cpu::DispatchExecutor,
    system_tables::CoordinatorRuntimeMetadata, view::LocalViewSnapshot,
};
use async_trait::async_trait;
use novarocks_connector_types::CatalogName;
use novarocks_sql::planning::catalog::PlannerMemoryCatalog;
use std::sync::RwLock;

/// Test observation of actual catalog needs, before the first provider call.
#[derive(Clone, Default)]
pub struct ReadRequests {
    #[cfg(any(test, feature = "test-support"))]
    pub count: Option<Arc<std::sync::atomic::AtomicUsize>>,
}
impl ReadRequests {
    pub const fn new() -> Self {
        Self {
            #[cfg(any(test, feature = "test-support"))]
            count: None,
        }
    }
    pub fn observe(&self, _needs: usize) {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(count) = &self.count {
            count.fetch_add(_needs, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

pub trait ReadCatalog: Send + Sync {
    fn open(&self, requests: ReadRequests) -> Result<Arc<dyn OriginalCatalog>, String>;
    fn with_runtime_metadata(
        &self,
        metadata: Option<Arc<CoordinatorRuntimeMetadata>>,
    ) -> Arc<dyn ReadCatalog>;
    fn blocking_io(&self) -> &ConnectorBlockingIoSupervisor;
    fn dispatch_executor(&self) -> &DispatchExecutor;
    fn local(&self) -> &Arc<RwLock<PlannerMemoryCatalog>>;
}

pub type ReadScope = StatementFactScope<dyn OriginalCatalog>;

/// All observations for one compilation, including every later planning round.
#[async_trait]
pub trait OriginalCatalog: Send + Sync {
    fn qualify(&self, candidates: &[CatalogName])
    -> Result<CatalogQualifications, SqlCompileError>;
    fn install_qualification_source(&self, cpu: &CoordinatorPlanningCpuSource);
    fn capture_local_views(&self, views: LocalViewSnapshot) -> Result<(), SqlCompileError>;
    async fn seal_catalog_observations(&self);
    fn install(
        &self,
        scope: ReadScope,
        custody: &CoordinatorCompletionCustody,
        session: ConnectorSession,
        inputs: Arc<SessionPropertyInputs>,
    ) -> Result<(), String>;
    fn logical(&self, scope: ReadScope) -> Arc<dyn LogicalCatalog>;
}

#[async_trait]
pub trait LogicalCatalog: CatalogFactPort {
    async fn resolve_table_changes(
        &self,
        session: ConnectorSession,
        needs: &[TableChangesNeed],
    ) -> Result<Vec<TableChangesFact>, SqlCompileError>;
}

impl ReadScope {
    /// Restore the concrete store held by this catalog for its typed fact providers.
    pub fn into_original<B>(self, bindings: Arc<B>) -> StatementFactScope<B> {
        StatementFactScope {
            access: self.access.into_original(bindings),
            system_table_sources: self.system_table_sources,
            read_purpose: self.read_purpose,
            statement_start: self.statement_start,
            planning: self.planning,
            #[cfg(novarocks_dev_controls)]
            statistics_requests: self.statistics_requests,
            #[cfg(novarocks_dev_controls)]
            rewrite_observation: self.rewrite_observation,
            query_local_overlays: self.query_local_overlays,
        }
    }

    pub fn logical(self) -> Arc<dyn LogicalCatalog> {
        let original = self.access.bindings().clone();
        original.logical(self)
    }
}
pub fn install_read(
    custody: &CoordinatorCompletionCustody,
    scope: ReadScope,
    session: ConnectorSession,
    inputs: Arc<SessionPropertyInputs>,
) -> Result<(), String> {
    let original = scope.access.bindings().clone();
    original.install(scope, custody, session, inputs)
}
